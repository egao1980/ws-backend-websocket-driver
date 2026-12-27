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

(defstruct (%server-link (:constructor %make-server-link ()) (:conc-name %server-link-))
  "What a server's close needs of its reader (#49). STREAM: while the reader runs, else NIL.
EXIT is signalled when it ends. DROPPED-P: the peer's time is over."
  (stream nil)
  (exit (bt2:make-semaphore :name "ws server reader exit"))
  (dropped-p nil))

(defun %ws-server-class ()
  "%WS-SERVER: websocket-driver's SERVER with this backend's part (deflate,
limits, its own read loop). Made once websocket-driver-server is loaded (it
is loaded on demand)."
  (or (find-class '%ws-server nil)
      (progn
        (eval `(defclass %ws-server (%driver-mixin
                                     ,(%sym :websocket-driver.ws.server "SERVER"))
                 ((max-frame-size :initarg :max-frame-size :initform nil
                                  :reader %server-max-frame-size)
                  (ping-interval :initarg :ping-interval :initform nil
                                 :reader %server-ping-interval)
                  (link :initform (%make-server-link) :reader %server-link))))
        (eval '(defmethod websocket-driver.ws.base:start-connection
                ((server %ws-server) &key)
                (%start-server-connection server)))
        (find-class '%ws-server))))

;; The reader of %WS-SERVER's slot; the class is made at run time.
(declaim (ftype function %server-max-frame-size %server-ping-interval %server-link))

(defun %silence-p (condition)
  "True when CONDITION says only that a read waited too long: io-socket's timeout, or this
Lisp's own on the stream of another HTTP server."
  (or (%timeout-condition-p condition)
      (typep condition 'usocket:timeout-error)
      #+sbcl (typep condition 'sb-sys:io-timeout)
      #+ccl (typep condition 'ccl:communication-deadline-expired)))

(defun %seconds-since (time)
  (/ (- (get-internal-real-time) time) internal-time-units-per-second))

(defun %await-server-frame (server stream)
  "The first octet of the next frame from STREAM, or NIL at its end or on a transport error.
A connection may be silent for as long as its peer is there (#53): after the server's
ping interval without an octet the peer is sent a Ping, and when as long passes again it
is gone: NIL and the timeout condition."
  (let ((interval (%server-ping-interval server))
        (since (get-internal-real-time))
        (asked nil))
    (loop
      (handler-case (return (read-byte stream nil nil))
        (error (condition)
          (when (or (not (%silence-p condition))
                    (%server-link-dropped-p (%server-link server)))
            (return nil))
          ;; A stream may wake early, or have a timeout of its own.
          (when (and interval (>= (+ (%seconds-since since) 1/20) interval))
            (when asked (return (values nil condition)))
            (handler-case (websocket-driver.ws.base:send
                           server (make-array 0 :element-type '(unsigned-byte 8)) :type :ping)
              ;; A peer that cannot be asked is gone as well.
              (error () (return nil)))
            (setf asked t
                  since (get-internal-real-time))))))))

(defun %read-server-frame (server stream limit)
  "The next client frame from STREAM, or NIL at end of file or on a
transport error. With NIL comes the condition to report, if there is one: a
peer that answers no Ping, or a frame declaring more than LIMIT octets, which
is refused before anything is allocated for it (#37)."
  (multiple-value-bind (first silence) (%await-server-frame server stream)
    (if (null first)
        (values nil silence)
        (handler-case (%read-frame-octets stream limit first)
          (ws-driver-message-too-large (e)
            (values nil e))
          ;; A reset, a closed stream or a frame that stalls ends the
          ;; connection, as websocket-driver's own reader treats it.
          (error () nil)))))

(defun %deadline-stream (stream)
  "The io-socket stream under STREAM, the stream of an HTTP server's connection, or NIL."
  (let ((raw (if (%wrapped-tls-p stream)
                 (io-socket:tls-stream-raw stream)
                 stream)))
    (and (typep raw 'io-socket:deadline-stream) raw)))

(defun %leave-request-timeout (server stream)
  "The read timeout of the HTTP server's STREAM is for requests (#53). SERVER's reader waits
in steps of its ping interval instead, or for ever. A stream that is not io-socket's keeps
its own timeout, which %AWAIT-SERVER-FRAME takes for silence."
  (let ((raw (%deadline-stream stream)))
    (when raw
      (setf (io-socket:deadline-stream-read-timeout raw)
            (%server-ping-interval server)))))

(defun %drop-server (link)
  "End the connection of LINK's reader, from any thread. A stream that is not io-socket's
is not safe to close from here: its reader sees DROPPED-P at its next timeout."
  (setf (%server-link-dropped-p link) t)
  (let* ((stream (%server-link-stream link))
         (raw (and stream (%deadline-stream stream))))
    (when raw
      (ignore-errors (io-socket:deadline-stream-shutdown raw)))))

(defun %call-with-server-close-bound (server timeout close)
  "Call CLOSE, which sends SERVER's Close frame. The peer has TIMEOUT seconds to answer it,
and to take it: then the connection is dropped (#49). NIL or 0: dropped after the frame."
  (let ((link (%server-link server)))
    (cond ((null (%server-link-stream link)) (funcall close))
          ((member timeout '(nil 0))
           (funcall close)
           (%drop-server link))
          (t
           ;; Started first: the write itself hangs when the peer reads nothing.
           (bt2:make-thread (lambda ()
                              (unless (bt2:wait-on-semaphore (%server-link-exit link)
                                                             :timeout timeout)
                                (%drop-server link)))
                            :name "websocket server close")
           (funcall close)))))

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
             (progn
               (setf (%server-link-stream (%server-link server)) stream)
               (%leave-request-timeout server stream)
               (loop while (open-stream-p stream)
                     do (multiple-value-bind (frame failure)
                            (%read-server-frame server stream limit)
                          (when failure
                            (if (typep failure 'ws-driver-message-too-large)
                                (%fail-driver server failure 1009)
                                (%report-io-timeout server failure "wait for the peer's Pong"))
                            (return))
                          (unless (and frame
                                       (%parse-frame server frame)
                                       ;; The close handshake is over (#36).
                                       (not (eq (wsd:ready-state server) :closed)))
                            (return)))))
          (unless (eq (wsd:ready-state server) :closed)
            (ignore-errors (websocket-driver.ws.base:close-connection server)))
          (setf (wsd:ready-state server) :closed)
          (wsd:emit :close server :code 1006 :reason "websocket connection closed")
          ;; The server closes TCP first (RFC 6455 7.1.1): websocket-driver's
          ;; CLOSE-SOCKET only flushes under Hunchentoot, which left the client
          ;; :CLOSING (#36).
          (let ((link (%server-link server)))
            (setf (%server-link-stream link) nil)
            (ignore-errors (close stream))
            (bt2:signal-semaphore (%server-link-exit link))))))))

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
                              :max-message-size max-message-size :close-timeout (backend-close-timeout backend))))
    (change-class driver (%ws-server-class)
                  :connection conn
                  :ping-interval (backend-ping-interval backend)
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
