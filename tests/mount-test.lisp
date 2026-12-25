(in-package #:ws-backend-websocket-driver/tests)

;;; ws-protocol#25: a websocket mounted in the user's own Clack app with
;;; WS:UPGRADE (no MAKE-SERVER, no backend internals), next to a plain route.

(defun %mounted-app (backend opened &key protocols)
  (lambda (env)
    (if (equal (getf env :path-info) "/ws")
        (ws:upgrade env
                    :backend backend
                    :protocols protocols
                    :on-connect (lambda (conn)
                                  (funcall opened conn)
                                  (ws:on conn :message
                                         (lambda (msg)
                                           (ws:send conn (format nil "echo:~A" msg))))))
        '(200 (:content-type "text/plain") ("plain route")))))

(defun %clackup-on-free-port (app)
  "Start APP on Hunchentoot in a thread → (values handler port)."
  (loop for attempt from 1 to 8
        for port = (+ 22000 (random 4000))
        do (handler-case
               (let ((handler (clack:clackup app :server :hunchentoot
                                                 :address "127.0.0.1" :port port
                                                 :use-thread t :debug nil :silent t)))
                 (sleep 0.25)
                 (return (values handler port)))
             (error (e)
               (when (= attempt 8)
                 (error "mounted app failed to bind: ~A" e))))))

(defun %http-get-status-line (port path)
  (usocket:with-client-socket (socket stream "127.0.0.1" port)
    (format stream "GET ~A HTTP/1.1~C~CHost: 127.0.0.1~C~CConnection: close~C~C~C~C"
            path #\Return #\Linefeed #\Return #\Linefeed
            #\Return #\Linefeed #\Return #\Linefeed)
    (force-output stream)
    (string-right-trim '(#\Return) (read-line stream nil ""))))

(deftest upgrade-in-own-clack-app-roundtrip
  (let* ((backend (make-websocket-driver-backend))
         (server-conn nil)
         (got nil)
         (handler nil))
    (unwind-protect
         (multiple-value-bind (h port)
             (%clackup-on-free-port
              (%mounted-app backend (lambda (conn) (setf server-conn conn))))
           (setf handler h)
           (ok (search "200" (%http-get-status-line port "/"))
               "the app's own route still answers")
           (ws:with-connection (conn (format nil "ws://127.0.0.1:~A/ws" port)
                                     :backend backend)
             (ws:on conn :message (lambda (msg) (setf got msg)))
             (ws:send conn "hi")
             (ok (%wait (lambda () (equal got "echo:hi"))) "message round trip")
             (ok (typep server-conn 'websocket-driver-connection))
             (ok (eq :open (ready-state server-conn))
                 "ACCEPT-RESPONSE set the server side :open")))
      (when handler
        (clack:stop handler)))))

;;; #45, ws-protocol#35: the server selects a subprotocol and both ends know it.

(deftest-parametrize upgrade-selects-a-subprotocol
    ((offered supported expected)
     :ids ("servers-first" "one-in-common" "client-offers-none")
     ('("chat" "ui-wire.1") '("ui-wire.1" "chat") "ui-wire.1")
     ('("chat" "ui-wire.1") '("mqtt" "chat") "chat")
     ('() '("ui-wire.1") nil))
  (let* ((backend (make-websocket-driver-backend))
         (server-conn nil)
         (seen-in-on-connect :unset)
         (got nil)
         (handler nil))
    (unwind-protect
         (multiple-value-bind (h port)
             (%clackup-on-free-port
              (%mounted-app backend
                            (lambda (conn)
                              (setf server-conn conn
                                    seen-in-on-connect (connection-protocol conn)))
                            :protocols supported))
           (setf handler h)
           (ws:with-connection (conn (format nil "ws://127.0.0.1:~A/ws" port)
                                     :backend backend :protocols offered)
             (ws:on conn :message (lambda (msg) (setf got msg)))
             (ws:send conn "hi")
             (ok (%wait (lambda () (equal got "echo:hi"))) "connected")
             (ok (equal expected (connection-protocol conn)) "the client's end")
             (ok (equal expected (connection-protocol server-conn)) "the server's end")
             (ok (equal expected seen-in-on-connect) "known in ON-CONNECT")))
      (when handler
        (clack:stop handler)))))

(deftest-parametrize a-client-that-offered-refuses-an-answer-that-names-none
    ((offered supported)
     :ids ("none-in-common" "server-speaks-none")
     ('("chat") '("ui-wire.1"))
     ('("chat") '()))
  ;; As a browser does: before #45 this was every client with :PROTOCOLS.
  (let* ((backend (make-websocket-driver-backend))
         (handler nil))
    (unwind-protect
         (multiple-value-bind (h port)
             (%clackup-on-free-port
              (%mounted-app backend #'identity :protocols supported))
           (setf handler h)
           (ok (signals (ws:close (ws:connect (format nil "ws://127.0.0.1:~A/ws" port)
                                              :backend backend :protocols offered))
                        'ws-connection-error)))
      (when handler
        (clack:stop handler)))))

(deftest make-server-selects-a-subprotocol
  (let* ((backend (make-websocket-driver-backend))
         (server-conn nil)
         (port (+ 26000 (random 2000)))
         (server (ws:make-server :backend backend :host "127.0.0.1" :port port
                                 :path "/ws" :protocols '("ui-wire.1")
                                 :on-connect (lambda (conn) (setf server-conn conn)))))
    (ok (equal '("ui-wire.1") (ws-server-protocols server)))
    (start-ws-server server)
    (unwind-protect
         (ws:with-connection (conn (format nil "ws://127.0.0.1:~A/ws" port)
                                   :backend backend :protocols '("ui-wire.1"))
           (ok (equal "ui-wire.1" (connection-protocol conn)))
           (ok (%wait (lambda () server-conn)))
           (ok (equal "ui-wire.1" (connection-protocol server-conn))))
      (stop-ws-server server))))

(deftest the-server-system-names-what-the-h1-server-loads
  (let ((names (mapcar (lambda (dep) (if (consp dep) (second dep) dep))
                       (asdf:system-depends-on
                        (asdf:find-system "ws-backend-websocket-driver/server")))))
    (dolist (name '("ws-backend-websocket-driver" "websocket-driver-server"
                    "clack" "clack-handler-hunchentoot"))
      (ok (member name names :test #'string=) name))))
