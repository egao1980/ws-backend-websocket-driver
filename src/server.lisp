(in-package #:ws-backend-websocket-driver)

;;; H1 Upgrade server via websocket-driver-server + Clack/Hunchentoot.
;;; Soft-loaded: the client system does not intern MAKE-SERVER.

(defun %ensure-ws-server-deps ()
  (%ensure-system "websocket-driver-server")
  (%ensure-system "clack")
  (%ensure-system "clack-handler-hunchentoot")
  t)

(defun %sym (package name)
  (or (and (find-package package) (find-symbol name package))
      (error "missing ~A:~A (load server deps first)" package name)))

(defun %call (package name &rest args)
  (apply (%sym package name) args))

(defun %ws-server-class ()
  "%WS-SERVER: websocket-driver's SERVER with this backend's part (deflate,
limits, its own read loop). Made once websocket-driver-server is loaded (it
is loaded on demand)."
  (or (find-class '%ws-server nil)
      (progn
        (eval `(defclass %ws-server (%driver-mixin
                                     ,(%sym :websocket-driver.ws.server "SERVER"))
                 ((max-frame-size :initarg :max-frame-size :initform nil
                                  :reader %server-max-frame-size))))
        (eval '(defmethod websocket-driver.ws.base:start-connection
                ((server %ws-server) &key)
                (%start-server-connection server)))
        (find-class '%ws-server))))

;; The reader of %WS-SERVER's slot; the class is made at run time.
(declaim (ftype function %server-max-frame-size))

(defun %read-server-frame (stream limit)
  "The next client frame from STREAM, or NIL at end of file or on a
transport error. A frame declaring more than LIMIT octets is refused before
anything is allocated for it: NIL and the WS-DRIVER-MESSAGE-TOO-LARGE (#37)."
  (handler-case (%read-frame-octets stream limit)
    (ws-driver-message-too-large (e)
      (values nil e))
    ;; A reset or a closed stream ends the connection, as websocket-driver's
    ;; own reader treats it.
    (error () nil)))

(defun %start-server-connection (server)
  "websocket-driver's server START-CONNECTION with this backend's reader:
frames come through %READ-FRAME-OCTETS, bounded by the server's
max-frame-size (#37), not READ-WEBSOCKET-FRAME, which allocates the length
the client declares. A frame over it fails the connection with 1009."
  (unless (eq (wsd:ready-state server) :connecting)
    (return-from %start-server-connection))
  (let ((socket (wsd:socket server)))
    (funcall (fdefinition (list 'setf (%sym :clack.socket "READ-CALLBACK")))
             (lambda (data &key (start 0) end)
               (websocket-driver.ws.base:parse server data :start start :end end))
             socket)
    (websocket-driver.ws.base:send-handshake-response
     server
     :callback (lambda ()
                 (unless (eq (wsd:ready-state server) :closed)
                   (websocket-driver.ws.base:open-connection server))))
    (unless (%call :clack.socket "SOCKET-ASYNC-P" socket)
      (let ((stream (%call :clack.socket "SOCKET-STREAM" socket))
            (limit (%server-max-frame-size server)))
        (unwind-protect
             (loop while (open-stream-p stream)
                   do (multiple-value-bind (frame failure)
                          (%read-server-frame stream limit)
                        (when failure
                          (%fail-driver server failure 1009)
                          (return))
                        (unless (and frame
                                     (%parse-frame server frame)
                                     ;; The close handshake is over (#36).
                                     (not (eq (wsd:ready-state server) :closed)))
                          (return))))
          (unless (eq (wsd:ready-state server) :closed)
            (ignore-errors (websocket-driver.ws.base:close-connection server)))
          (setf (wsd:ready-state server) :closed)
          (wsd:emit :close server :code 1006 :reason "websocket connection closed")
          ;; The server closes TCP first (RFC 6455 7.1.1): websocket-driver's
          ;; CLOSE-SOCKET only flushes under Hunchentoot, which left the client
          ;; :CLOSING (#36).
          (ignore-errors (close stream)))))))

(defmethod accept ((backend websocket-driver-backend) env &key compression protocols)
  "PROTOCOLS (ws-protocol 0.9.0): the subprotocols this server speaks, in its
order of preference. The first one the client offered is named in the answer
and is CONNECTION-PROTOCOL of the result; none in common: the answer names
none."
  (%ensure-ws-server-deps)
  (let* ((want (normalize-ws-compression compression))
         (offer (env-sec-websocket-extensions env))
         (accept-p (and (eq want :deflate)
                        (permessage-deflate-accepted-p offer)))
         (extra (when accept-p
                  (list (cons "sec-websocket-extensions"
                              (permessage-deflate-response)))))
         (protocol (ws-protocol:select-ws-protocol
                    (ws-protocol:env-sec-websocket-protocol env) protocols))
         (make-server (%sym :websocket-driver "MAKE-SERVER"))
         (max-message-size (backend-max-message-size backend))
         ;; websocket-driver answers with the first name the client offered
         ;; that is in :ACCEPT-PROTOCOLS: given the one selected, it is that.
         (driver (apply make-server env
                        :max-length max-message-size
                        (append (when protocol (list :accept-protocols (list protocol)))
                                (when extra (list :additional-headers extra)))))
         (path (or (getf env :path-info) (getf env :request-uri) ""))
         (conn (make-instance 'websocket-driver-connection
                              :driver driver
                              :url path
                              :ready-state :connecting
                              :role :server
                              :protocol protocol
                              :deflate-p accept-p
                              :max-message-size max-message-size)))
    (change-class driver (%ws-server-class)
                  :connection conn
                  ;; A frame longer than a whole message is refused as early.
                  :max-frame-size (min (backend-max-frame-size backend) max-message-size))
    (when accept-p
      (%install-deflate-parser conn)
      (%install-deflate-send conn))
    conn))

(defmethod accept-response ((connection websocket-driver-connection))
  "Clack response (H1: the responder lambda) that writes the Upgrade
handshake, starts the driver's read loop and sets the ready state :OPEN."
  (lambda (responder)
    (declare (ignore responder))
    (%call :websocket-driver "START-CONNECTION" (connection-driver connection))
    (setf (ws-protocol:ready-state connection) :open)))

(defun %upgrade-app (backend path on-connect &key compression protocols)
  (lambda (env)
    (let ((req (or (getf env :path-info) (getf env :request-uri) "")))
      (if (or (null path)
              (string= req path)
              (and (stringp req) (search path req)))
          (ws:upgrade env :backend backend :compression compression
                          :protocols protocols
                          :on-connect on-connect)
          '(404 (:content-type "text/plain") ("nope"))))))

(defmethod make-ws-server ((backend websocket-driver-backend)
                           &key (host "127.0.0.1") port (path "/echo")
                             ssl-cert ssl-key on-connect (transport :auto)
                             compression protocols)
  "PROTOCOLS (ws-protocol 0.9.0) as for ACCEPT. The :http/1.1 server selects;
the :http/2 server (RFC 8441) names none yet."
  (let* ((want (normalize-ws-transport transport))
         (resolved (if (eq want :auto) :http/1.1 want))
         (comp (normalize-ws-compression compression)))
    (when (and (eq resolved :http/2) (not (h2-ws-server-available-p)))
      (error 'ws-transport-not-available
             :requested :http/2
             :message "http2/server/threaded or fast-websocket not loadable"))
    (let ((server (make-instance 'ws-server
                                 :host host
                                 :port (or port 0)
                                 :path path
                                 :on-connect on-connect
                                 :compression comp
                                 :protocols protocols)))
      (setf (ws-server-impl server)
            (list :backend backend :ssl-cert ssl-cert :ssl-key ssl-key
                  :transport resolved :compression comp))
      server)))

(defmethod start-ws-server ((server ws-server) &key (background t))
  (when (ws-server-running-p server)
    (return-from start-ws-server server))
  (if (eq (getf (ws-server-impl server) :transport) :http/2)
      (%start-h2-ws-server server)
      (progn
        (%ensure-ws-server-deps)
        (let* ((impl (ws-server-impl server))
               (backend (getf impl :backend))
               (ssl-cert (getf impl :ssl-cert))
               (ssl-key (getf impl :ssl-key))
               (app (%upgrade-app backend
                                  (ws-server-path server)
                                  (ws-server-on-connect server)
                                  :compression
                                  (or (getf impl :compression)
                                      (ws-server-compression server))
                                  :protocols (ws-protocol:ws-server-protocols server)))
               (args (append (list app
                                   :server :hunchentoot
                                   :address (ws-server-host server)
                                   :port (ws-server-port server)
                                   :use-thread background
                                   :debug nil
                                   :silent t)
                             (when (and ssl-cert ssl-key)
                               (list :ssl t
                                     :ssl-cert-file (namestring ssl-cert)
                                     :ssl-key-file (namestring ssl-key))))))
          (setf (ws-server-impl server)
                (append (list :handler (apply (%sym :clack "CLACKUP") args)) impl)
                (ws-server-running-p server) t)
          (when background
            (sleep 0.25))
          server))))

(defmethod stop-ws-server :after ((server ws-server))
  (if (eq (getf (ws-server-impl server) :transport) :http/2)
      (%stop-h2-ws-server server)
      (let ((handler (getf (ws-server-impl server) :handler))
            (stop (and (find-package :clack) (find-symbol "STOP" :clack))))
        (when (and handler stop)
          (ignore-errors (funcall stop handler))))))
