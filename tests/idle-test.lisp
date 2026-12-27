(in-package #:ws-backend-websocket-driver/tests)

;;; #53: the HTTP server's read timeout is for requests. An upgraded connection may be
;;; silent; a client that vanished is found with a Ping.

(defun %call-with-idle-server (read-timeout backend function)
  "Call FUNCTION with the port of the stack's Hunchentoot server, whose request read timeout
is READ-TIMEOUT, a function that returns the server's events: (:message TEXT), (:error
CONDITION), (:close), oldest first, and one that returns its latest connection. Its app
echoes on /ws through BACKEND."
  (let* ((lock (bt2:make-lock))
         (events '())
         (connection nil)
         (server (http-server-protocol:serve
                  (lambda (env)
                    (ws:upgrade
                     env :backend backend
                     :on-connect
                     (lambda (conn)
                       (flet ((note (&rest event)
                                (bt2:with-lock-held (lock) (push event events))))
                         (ws:on conn :message (lambda (text)
                                                (note :message text)
                                                (ws:send conn text)))
                         (ws:on conn :error (lambda (condition) (note :error condition)))
                         (ws:on conn :close (lambda (&rest arguments)
                                              (declare (ignore arguments))
                                              (note :close)))
                         (bt2:with-lock-held (lock) (setf connection conn))))))
                  :backend (http-server-backend-hunchentoot:make-hunchentoot-backend
                            :read-timeout read-timeout)
                  :host "127.0.0.1" :port 0)))
    (unwind-protect
         (funcall function (http-server-protocol:server-port server)
                  (lambda () (bt2:with-lock-held (lock) (reverse events)))
                  (lambda () (bt2:with-lock-held (lock) connection)))
      (http-server-protocol:stop server))))

(deftest-parametrize a-silent-connection-outlives-the-request-timeout
    ((ping-interval)
     :ids ("no-ping" "ping" "default")
     (nil)
     (1/2)
     (30))
  (%call-with-idle-server
   1 (make-websocket-driver-backend :ping-interval ping-interval)
   (lambda (port events connection)
     (declare (ignore connection))
     (ws:with-connection (conn (format nil "ws://127.0.0.1:~D/ws" port)
                               :backend (make-websocket-driver-backend))
       (sleep 3)
       (ok (eq (ready-state conn) :open))
       (ok (null (funcall events)) "the server saw no end")
       (ws:send conn "still here")
       (ok (%wait (lambda () (equal (funcall events) '((:message "still here"))))))))))

(deftest a-peer-that-answers-no-ping-is-dropped
  (%call-with-idle-server
   20 (make-websocket-driver-backend :ping-interval 1/2)
   (lambda (port events connection)
     (declare (ignore connection))
     (let* ((sock (%raw-upgrade port "/ws"))
            (stream (usocket:socket-stream sock)))
       (unwind-protect
            (progn
              (ok (equalp (websocket-driver.ws.base:read-websocket-frame stream)
                          (%octets #x89 0))
                  "it is asked with a Ping")
              (ok (%wait (lambda () (find :close (funcall events) :key #'first)) :timeout 3)
                  "the server gives it up")
              (ok (typep (second (find :error (funcall events) :key #'first))
                         'ws-protocol:ws-timeout-error)
                  "and says why"))
         (usocket:socket-close sock))))))

(deftest a-frame-that-stalls-half-way-is-dropped
  (%call-with-idle-server
   20 (make-websocket-driver-backend :ping-interval 1/2)
   (lambda (port events connection)
     (declare (ignore connection))
     (let* ((sock (%raw-upgrade port "/ws"))
            (stream (usocket:socket-stream sock)))
       (unwind-protect
            (progn
              (write-sequence (%octets #x81 #x85 1 2 3) stream)
              (force-output stream)
              (ok (%wait (lambda () (find :close (funcall events) :key #'first)) :timeout 3)))
         (usocket:socket-close sock))))))
