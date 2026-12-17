(in-package #:ws-backend-websocket-driver/tests)

;;; Frame and message limits (#30, #31), a bad compressed message (#32),
;;; concurrent deflate connects (#34). Raw in-process peers on 127.0.0.1;
;;; inputs are a few MiB at most.

(defun %masked-close-code (frame)
  "The status code of FRAME, a client's masked close frame (octets), or NIL."
  (when (and frame
             (>= (length frame) 8)
             (= (logand (aref frame 0) #x0F) 8))
    (let ((mask (subseq frame 2 6)))
      (logior (ash (logxor (aref frame 6) (aref mask 0)) 8)
              (logxor (aref frame 7) (aref mask 1))))))

(defun %peer-sends (octets box &key extensions)
  "A raw peer: upgrade (answering EXTENSIONS), write OCTETS, then put the
close code of the client's first frame in (CAR BOX) and wait for EOF."
  (lambda (s)
    (%upgrade-then s
                   (lambda (s)
                     (write-sequence octets s)
                     (force-output s)
                     (setf (car box)
                           (or (%masked-close-code
                                (ignore-errors
                                 (websocket-driver.ws.base:read-websocket-frame s)))
                               :none))
                     (%drain s))
                   :extensions extensions)))

(defun %rsv1-frame (payload type)
  "An unmasked server frame of TYPE carrying PAYLOAD with RSV1 set."
  (let ((frame (fast-websocket:compose-frame payload :type type :masking nil)))
    (setf (aref frame 0) (logior (aref frame 0) #x40))
    frame))

(defun %octets (&rest octets)
  (coerce octets '(vector (unsigned-byte 8))))

(defun %watch-connection (conn)
  "Record CONN's events. Returns a function of one key: :ERRORS (conditions
or reasons, oldest first), :CLOSE-CODES and :MESSAGES."
  (let ((lock (bt2:make-lock))
        (errors '())
        (codes '())
        (messages '()))
    (ws:on conn :error (lambda (e) (bt2:with-lock-held (lock) (push e errors))))
    (ws:on conn :close (lambda (&key code reason)
                         (declare (ignore reason))
                         (bt2:with-lock-held (lock) (push (or code :none) codes))))
    (ws:on conn :message (lambda (m) (bt2:with-lock-held (lock) (push m messages))))
    (lambda (key)
      (bt2:with-lock-held (lock)
        (reverse (ecase key
                   (:errors errors)
                   (:close-codes codes)
                   (:messages messages)))))))

(defun %refused-assertions (watch box conn code condition-type)
  "CONN reported CONDITION-TYPE on :ERROR, closed with CODE, and the peer
got a close frame with CODE."
  (ok (%wait (lambda () (funcall watch :errors)) :timeout 5.0) "an :ERROR event")
  (let ((e (first (funcall watch :errors))))
    (ok (typep e condition-type) (format nil "the :ERROR is a ~S (~S)" condition-type e)))
  (ok (%wait (lambda () (member code (funcall watch :close-codes))) :timeout 5.0)
      (format nil ":close with code ~D (~S)" code (funcall watch :close-codes)))
  (ok (%wait (lambda () (eq :closed (ready-state conn))) :timeout 5.0) "state :closed")
  (ok (%wait (lambda () (car box)) :timeout 5.0)
      "the peer read the client's close frame")
  (ok (eql code (car box)) (format nil "the peer got close code ~D (~S)" code (car box)))
  (ok (null (funcall watch :messages)) "no message delivered"))

(deftest oversized-frame-header-is-refused-before-allocation
  "#30: a peer declares an 8 MiB frame and sends no payload. Over
:max-frame-size the client refuses it (close 1009) without allocating it.
The second of two connections is measured: the first warms the image up."
  (let ((box (list nil)))
    (%call-with-raw-server
     (%peer-sends (%octets #x82 #x7F 0 0 0 0 0 #x80 0 0) box)
     (lambda (port)
       (dotimes (i 2)
         (setf (car box) nil)
         (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5
                                                             :max-frame-size 65536))
                (before #+sbcl (sb-ext:get-bytes-consed) #-sbcl 0)
                (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port)))
                (watch (%watch-connection conn)))
           (%refused-assertions watch box conn 1009 'ws-driver-message-too-large)
           #+sbcl
           (when (= i 1)
             (let ((consed (- (sb-ext:get-bytes-consed) before)))
               (ok (< consed (* 4 1024 1024))
                   (format nil "consed ~:D bytes, under 4 MiB" consed))))
           (ws:close conn)))))))

(deftest client-max-message-octets-bounds-frames
  "#39: ws-protocol 0.8.0's client :max-message-octets. A peer declares an
8 MiB frame; with the backend's defaults (16 MiB) and :max-message-octets
64 KiB the client refuses it (close 1009) before allocating it."
  (let ((box (list nil)))
    (%call-with-raw-server
     (%peer-sends (%octets #x82 #x7F 0 0 0 0 0 #x80 0 0) box)
     (lambda (port)
       (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5))
              (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port)
                                :max-message-octets 65536))
              (watch (%watch-connection conn)))
         (%refused-assertions watch box conn 1009 'ws-driver-message-too-large)
         (ws:close conn))))))

(defun %timed-close (conn)
  "Seconds WS:CLOSE of CONN takes."
  (let ((start (get-internal-real-time)))
    (ws:close conn)
    (/ (- (get-internal-real-time) start) internal-time-units-per-second)))

(deftest client-close-waits-close-timeout-for-the-reply
  "#39: ws-protocol 0.8.0's client :close-timeout. WS:CLOSE sends a Close
frame (1000) and waits for the peer's Close at most that long; a peer that
never answers is dropped once it passes. 0: no wait."
  (dolist (case '((0.5 0.4 3.0) (0 0 0.4)))
    (destructuring-bind (timeout at-least under) case
      (let ((box (list nil)))
        (%call-with-raw-server
         (%peer-sends (%octets) box)
         (lambda (port)
           (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5))
                  (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port)
                                    :close-timeout timeout))
                  (took (%timed-close conn)))
             (ok (<= at-least took under)
                 (format nil ":close-timeout ~A: close took ~,2F s" timeout took))
             (ok (%wait (lambda () (car box)) :timeout 5.0) "the peer read a frame")
             (ok (eql 1000 (car box))
                 (format nil "the peer got close code 1000 (~S)" (car box)))
             (ok (eq :closed (ready-state conn)) "state :closed"))))))))

(deftest client-close-ends-when-the-peer-answers
  "#39: a peer that answers the Close frame ends WS:CLOSE well before
:close-timeout."
  (multiple-value-bind (server url)
      (%start-deflate-server (lambda (c) (declare (ignore c))))
    (unwind-protect
         (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5))
                (conn (ws:connect url :close-timeout 5))
                (took (%timed-close conn)))
           (ok (< took 2.0) (format nil "close took ~,2F s" took))
           (ok (eq :closed (ready-state conn)) "state :closed"))
      (stop-ws-server server))))

(deftest frame-under-the-limit-still-arrives
  "A frame just under :max-frame-size, sent in two parts, is delivered."
  (let* ((payload (make-array 70000 :element-type '(unsigned-byte 8)
                                    :initial-element 7))
         (frame (fast-websocket:compose-frame payload :type :binary :masking nil)))
    (%call-with-raw-server
     (lambda (s)
       (%upgrade-then s (lambda (s)
                          (write-sequence frame s :end 100)
                          (force-output s)
                          (sleep 0.1)
                          (write-sequence frame s :start 100)
                          (force-output s)
                          (%drain s))))
     (lambda (port)
       (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5
                                                           :max-frame-size 70000))
              (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port)))
              (watch (%watch-connection conn)))
         (ok (%wait (lambda () (funcall watch :messages)) :timeout 5.0) "delivered")
         (ok (equalp payload (first (funcall watch :messages))) "intact")
         (ok (null (funcall watch :errors)) "no :ERROR")
         (ws:close conn))))))

(deftest inflate-past-the-limit-is-refused
  "#31: one RSV1 message that inflates to 1 MiB, over :max-message-size
64 KiB: close 1009, no message, the output never allocated."
  (let* ((box (list nil))
         (bomb (%rsv1-frame (deflate-message
                             (make-array (* 1024 1024) :element-type '(unsigned-byte 8)
                                                       :initial-element 0))
                            :binary)))
    (%call-with-raw-server
     (%peer-sends bomb box :extensions (permessage-deflate-response))
     (lambda (port)
       (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5
                                                           :max-message-size 65536))
              (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port)
                                :compression :deflate))
              (watch (%watch-connection conn)))
         (ok (connection-deflate-p conn) "deflate negotiated")
         (%refused-assertions watch box conn 1009 'ws-driver-message-too-large)
         (ok (typep (ws-error-cause (first (funcall watch :errors)))
                    'compression-protocol:compression-limit-exceeded)
             "caused by compression-limit-exceeded")
         (ws:close conn))))))

(deftest server-refuses-an-inflate-bomb
  "#31, server side: a client's message that inflates past the server
backend's :max-message-size is an :ERROR on the server connection, which
closes; the server's handler never sees it."
  (let* ((lock (bt2:make-lock))
         (server-errors '())
         (server-messages '())
         (backend (make-websocket-driver-backend :max-message-size 65536))
         (port (+ 21000 (random 2000)))
         (server (make-ws-server backend :host "127.0.0.1" :port port :path "/echo"
                                         :compression :deflate
                                         :on-connect
                                         (lambda (c)
                                           (ws:on c :error
                                                  (lambda (e)
                                                    (bt2:with-lock-held (lock)
                                                      (push e server-errors))))
                                           (ws:on c :message
                                                  (lambda (m)
                                                    (bt2:with-lock-held (lock)
                                                      (push m server-messages))))))))
    (start-ws-server server)
    (unwind-protect
         (let* ((*ws-backend* (make-websocket-driver-backend))
                (conn (ws:connect (format nil "ws://127.0.0.1:~D/echo" port)
                                  :compression :deflate)))
           (ok (connection-deflate-p conn) "deflate negotiated")
           (ws:send conn (make-array (* 1024 1024) :element-type '(unsigned-byte 8)
                                                   :initial-element 0))
           (ok (%wait (lambda () (bt2:with-lock-held (lock) server-errors)) :timeout 5.0)
               "an :ERROR on the server connection")
           (ok (typep (bt2:with-lock-held (lock) (first server-errors))
                      'ws-driver-message-too-large)
               (format nil "a WS-DRIVER-MESSAGE-TOO-LARGE (~S)"
                       (bt2:with-lock-held (lock) server-errors)))
           (ok (%wait (lambda () (eq :closed (ready-state conn))) :timeout 5.0)
               ;; #36: the server closes TCP after the close handshake.
               (format nil "the client reached :closed (~S)" (ready-state conn)))
           (ok (null (bt2:with-lock-held (lock) server-messages)) "no message delivered")
           (ws:close conn))
      (stop-ws-server server))))

(defun %raw-upgrade (port path)
  "A raw client on 127.0.0.1:PORT, upgraded on PATH (response head read).
→ the usocket."
  (let* ((sock (usocket:socket-connect "127.0.0.1" port
                                       :element-type '(unsigned-byte 8)))
         (s (usocket:socket-stream sock))
         (crlf (format nil "~C~C" #\Return #\Linefeed)))
    (write-sequence
     (babel:string-to-octets
      (format nil "GET ~A HTTP/1.1~AHost: 127.0.0.1:~D~AUpgrade: websocket~A~
                   Connection: Upgrade~ASec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==~A~
                   Sec-WebSocket-Version: 13~A~A"
              path crlf port crlf crlf crlf crlf crlf crlf)
      :encoding :ascii)
     s)
    (force-output s)
    (let ((tail 0))
      (loop for b = (read-byte s nil nil)
            while b
            do (setf tail (logand #xFFFFFFFF (logior (ash tail 8) b)))
            until (= tail #x0D0A0D0A)))
    sock))

(defun %server-close-code (frame)
  "The status code of FRAME, a server's unmasked close frame, or NIL."
  (when (and frame
             (>= (length frame) 4)
             (= (logand (aref frame 0) #x0F) 8))
    (logior (ash (aref frame 2) 8) (aref frame 3))))

(defun %raw-close-code (sock &key (timeout 5.0))
  "The close code of the first frame the server sends on SOCK, :NONE for
another frame or end of file, NIL when nothing came within TIMEOUT."
  (let* ((box (list nil))
         (reader (bt2:make-thread
                  (lambda ()
                    (setf (car box)
                          (or (%server-close-code
                               (ignore-errors
                                 (websocket-driver.ws.base:read-websocket-frame
                                  (usocket:socket-stream sock))))
                              :none)))
                  :name "ws raw test reader")))
    (%wait (lambda () (car box)) :timeout timeout)
    (ignore-errors (usocket:socket-close sock))
    (ignore-errors (bt2:join-thread reader))
    (car box)))

(deftest server-refuses-an-oversized-frame-header
  "#37: a client declares an 8 MiB frame and sends no payload. Over the
server backend's :max-frame-size the server closes with 1009 and reports
WS-DRIVER-MESSAGE-TOO-LARGE, without allocating the frame. The second of
two connections is measured."
  (let* ((lock (bt2:make-lock))
         (server-errors '())
         (backend (make-websocket-driver-backend :max-frame-size 65536))
         (port (+ 23000 (random 2000)))
         (server (make-ws-server backend :host "127.0.0.1" :port port :path "/echo"
                                         :on-connect
                                 (lambda (c)
                                   (ws:on c :error
                                          (lambda (e)
                                            (bt2:with-lock-held (lock)
                                              (push e server-errors))))))))
    (start-ws-server server)
    (unwind-protect
         (dotimes (i 2)
           (let* ((before #+sbcl (sb-ext:get-bytes-consed) #-sbcl 0)
                  (sock (%raw-upgrade port "/echo"))
                  (s (usocket:socket-stream sock)))
             ;; FIN binary, masked, 64-bit length 8 MiB, mask key, no payload.
             (write-sequence (%octets #x82 #xFF 0 0 0 0 0 #x80 0 0 1 2 3 4) s)
             (force-output s)
             (let ((code (%raw-close-code sock)))
               (ok (eql 1009 code) (format nil "close 1009 (~S)" code)))
             #+sbcl
             (when (= i 1)
               (let ((consed (- (sb-ext:get-bytes-consed) before)))
                 (ok (< consed (* 1024 1024))
                     (format nil "consed ~:D bytes, under 1 MiB" consed))))))
      (stop-ws-server server))
    (ok (typep (bt2:with-lock-held (lock) (first server-errors))
               'ws-driver-message-too-large)
        (format nil "the server's :ERROR is a WS-DRIVER-MESSAGE-TOO-LARGE (~S)"
                (bt2:with-lock-held (lock) server-errors)))))

(deftest bad-compressed-message-is-an-error-event
  "#32: an RSV1 frame whose payload is no deflate stream (C1 01 FF) is an
:ERROR event and a close with 1007 from the read thread, which exits
normally."
  (let ((box (list nil)))
    (%call-with-raw-server
     (%peer-sends (%octets #xC1 #x01 #xFF) box
                  :extensions (permessage-deflate-response))
     (lambda (port)
       (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5))
              (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port)
                                :compression :deflate))
              (reader (%reader-thread conn))
              (watch (%watch-connection conn)))
         (%refused-assertions watch box conn 1007 'ws-protocol-error)
         (ok (%wait (lambda () (not (bt2:thread-alive-p reader))) :timeout 5.0)
             "the read thread exited")
         (ws:close conn))))))

(deftest concurrent-deflate-connects-each-negotiate
  "#34: eight threads connect with deflate at once, three times. Every
connection reports deflate, and fast-http:make-parser is left untouched."
  (let ((make-parser (symbol-function 'fast-http:make-parser))
        (missed '()))
    (multiple-value-bind (server url)
        (%start-deflate-server (lambda (c) (declare (ignore c))))
      (unwind-protect
           (dotimes (round 3)
             (let* ((lock (bt2:make-lock))
                    (conns '())
                    (threads
                      (loop repeat 8
                            collect (bt2:make-thread
                                     (lambda ()
                                       (let* ((*ws-backend* (make-websocket-driver-backend))
                                              (c (ws:connect url :compression :deflate)))
                                         (bt2:with-lock-held (lock) (push c conns))))
                                     :name "ws deflate connect test"))))
               (mapc #'bt2:join-thread threads)
               (push (count-if-not #'connection-deflate-p conns) missed)
               (mapc #'ws:close conns)))
        (stop-ws-server server)))
    (ok (every #'zerop missed)
        (format nil "connections without deflate per round: ~S" (reverse missed)))
    (ok (eq make-parser (symbol-function 'fast-http:make-parser))
        "fast-http:make-parser unchanged")))
