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
limits). Made once websocket-driver-server is loaded (it is loaded on demand)."
  (or (find-class '%ws-server nil)
      (progn
        (eval `(defclass %ws-server (%driver-mixin
                                     ,(%sym :websocket-driver.ws.server "SERVER"))
                 ()))
        (find-class '%ws-server))))

(defmethod accept ((backend websocket-driver-backend) env &key compression)
  (%ensure-ws-server-deps)
  (let* ((want (normalize-ws-compression compression))
         (offer (env-sec-websocket-extensions env))
         (accept-p (and (eq want :deflate)
                        (permessage-deflate-accepted-p offer)))
         (extra (when accept-p
                  (list (cons "sec-websocket-extensions"
                              (permessage-deflate-response)))))
         (make-server (%sym :websocket-driver "MAKE-SERVER"))
         (max-message-size (backend-max-message-size backend))
         (driver (apply make-server env
                        :max-length max-message-size
                        (when extra (list :additional-headers extra))))
         (path (or (getf env :path-info) (getf env :request-uri) ""))
         (conn (make-instance 'websocket-driver-connection
                              :driver driver
                              :url path
                              :ready-state :connecting
                              :role :server
                              :deflate-p accept-p
                              :max-message-size max-message-size)))
    (change-class driver (%ws-server-class) :connection conn)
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
    (setf (ws-protocol:%connection-ready-state connection) :open)))

(defun %upgrade-app (backend path on-connect &key compression)
  (lambda (env)
    (let ((req (or (getf env :path-info) (getf env :request-uri) "")))
      (if (or (null path)
              (string= req path)
              (and (stringp req) (search path req)))
          (ws:upgrade env :backend backend :compression compression
                          :on-connect on-connect)
          '(404 (:content-type "text/plain") ("nope"))))))

(defmethod make-ws-server ((backend websocket-driver-backend)
                           &key (host "127.0.0.1") port (path "/echo")
                             ssl-cert ssl-key on-connect (transport :auto)
                             compression)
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
                                 :compression comp)))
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
                                      (ws-server-compression server))))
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
