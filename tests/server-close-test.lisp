(in-package #:ws-backend-websocket-driver/tests)

;;; #49: a server's close ends within :close-timeout, whatever the peer does.

(defun %closed-event-p (events)
  (find :close (funcall events) :key #'first))

(deftest-parametrize a-silent-peer-does-not-outlive-a-servers-close
    ((close-timeout)
     :ids ("half-a-second" "no-wait" "none")
     (1/2)
     (0)
     (nil))
  (%call-with-idle-server
   20 (make-websocket-driver-backend :close-timeout close-timeout)
   (lambda (port events connection)
     (let ((sock (%raw-upgrade port "/ws")))
       (unwind-protect
            (progn
              (ok (%wait connection))
              (multiple-value-bind (condition seconds)
                  (%timed (lambda () (ws:close (funcall connection))))
                (ok (null condition))
                (ok (< seconds 1/4) "the caller does not wait for the peer"))
              (ok (%wait (lambda () (%closed-event-p events)) :timeout 3))
              (ok (eql (%raw-close-code sock) 1000)
                  "the peer was sent the Close frame"))
         (usocket:socket-close sock))))))

(deftest a-close-frees-a-send-to-a-peer-that-stopped-reading
  (%call-with-idle-server
   20 (make-websocket-driver-backend :close-timeout 1/2)
   (lambda (port events connection)
     (let ((sock (%raw-upgrade port "/ws")))
       (unwind-protect
            (progn
              (ok (%wait connection))
              (let ((sender (bt2:make-thread
                             (lambda ()
                               (handler-case
                                   (loop (ws:send (funcall connection)
                                                  (make-string 1000000 :initial-element #\x)))
                                 (error (condition) condition)))
                             :name "ws stuck sender")))
                (sleep 1)
                (ok (bt2:thread-alive-p sender) "the send hangs")
                (multiple-value-bind (condition seconds)
                    (%timed (lambda () (ws:close (funcall connection))))
                  (ok (null condition))
                  (ok (< seconds 3) "the close does not hang with it"))
                (ok (%wait (lambda () (not (bt2:thread-alive-p sender))) :timeout 3))
                (ok (typep (bt2:join-thread sender) 'ws-protocol:ws-connection-error))
                (ok (%wait (lambda () (%closed-event-p events)) :timeout 3))))
         (usocket:socket-close sock))))))
