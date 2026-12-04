(in-package #:ws-backend-websocket-driver/tests)

;;; ws-protocol#25: a websocket mounted in the user's own Clack app with
;;; WS:UPGRADE (no MAKE-SERVER, no backend internals), next to a plain route.

(defun %mounted-app (backend opened)
  (lambda (env)
    (if (equal (getf env :path-info) "/ws")
        (ws:upgrade env
                    :backend backend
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
