(in-package #:ws-backend-websocket-driver/tests)

;;; Bounded client I/O over io-socket (egao1980/io-protocol#7). Local
;;; in-process TCP servers only; every OS, Windows included.

(defun %call-with-raw-server (serve fn)
  "Listen on an ephemeral 127.0.0.1 port; call SERVE with the octet stream of
each accepted connection on its own thread, and FN with the port. The
listener and the connections are closed, and their threads joined, when FN
returns."
  (let* ((listener (usocket:socket-listen "127.0.0.1" 0 :reuse-address t
                                                        :element-type '(unsigned-byte 8)))
         (port (usocket:get-local-port listener))
         (stop nil)
         (lock (bt2:make-lock))
         (sockets '())
         (peers '())
         (thread
           (bt2:make-thread
            (lambda ()
              (loop until stop
                    ;; wait-for-input can return early (a GC signal): ask again.
                    do (when (ignore-errors
                               (usocket:wait-for-input listener :timeout 0.2 :ready-only t))
                         (let ((sock (ignore-errors (usocket:socket-accept listener))))
                           (when sock
                             (bt2:with-lock-held (lock)
                               (push sock sockets)
                               (push (bt2:make-thread
                                      (lambda ()
                                        (handler-case (funcall serve (usocket:socket-stream sock))
                                          (error () nil)))
                                      :name "ws timeout test peer")
                                     peers)))))))
            :name "ws timeout test listener")))
    (unwind-protect (funcall fn port)
      (setf stop t)
      (ignore-errors (bt2:join-thread thread))
      (dolist (sock (bt2:with-lock-held (lock) sockets))
        (ignore-errors (usocket:socket-close sock)))
      (ignore-errors (usocket:socket-close listener))
      (dolist (peer (bt2:with-lock-held (lock) peers))
        (bt2:join-thread peer)))))

(defun %drain (s)
  "Read and discard until EOF: a peer that listens but never answers."
  (loop while (read-byte s nil nil)))

(defun %read-request-head (s)
  "The HTTP request head from octet stream S as a string, through CRLF CRLF."
  (let ((octets '()))
    (loop for b = (read-byte s nil nil)
          while b
          do (push b octets)
          until (and (>= (length octets) 4)
                     (equal (subseq octets 0 4) '(10 13 10 13))))
    (map 'string #'code-char (nreverse octets))))

(defun %upgrade-then (s after &key extensions)
  "Answer the opening handshake on S with 101, then call AFTER with S.
EXTENSIONS: a Sec-WebSocket-Extensions value to answer with, or NIL."
  (let* ((head (%read-request-head s))
         (start (search "sec-websocket-key:" (string-downcase head)))
         (key (and start
                   (string-trim '(#\Space #\Return #\Newline #\Tab)
                                (subseq head (+ start 18)
                                        (position #\Return head :start start)))))
         (reply (format nil "HTTP/1.1 101 Switching Protocols~C~CUpgrade: websocket~C~C~
                             Connection: Upgrade~C~CSec-WebSocket-Accept: ~A~C~C~
                             ~@[Sec-WebSocket-Extensions: ~A~C~C~]~C~C"
                        #\Return #\Newline #\Return #\Newline #\Return #\Newline
                        (websocket-driver.util:generate-accept (coerce key 'simple-string))
                        #\Return #\Newline
                        extensions #\Return #\Newline
                        #\Return #\Newline)))
    (write-sequence (map '(vector (unsigned-byte 8)) #'char-code reply) s)
    (force-output s)
    (funcall after s)))

(defun %timed (thunk)
  "→ (values condition-or-nil seconds) of calling THUNK."
  (let* ((start (get-internal-real-time))
         (err (handler-case (progn (funcall thunk) nil)
                (error (e) e))))
    (values err (/ (- (get-internal-real-time) start)
                   internal-time-units-per-second))))

(defun %io-timeout-cause-p (e)
  (and (typep e 'ws-driver-timeout-error)
       (typep (ws-error-cause e) 'io-socket:io-timeout)))

(deftest connect-to-a-silent-server-is-a-timeout
  ;; The server accepts and never answers the HTTP Upgrade: the opening
  ;; handshake ends after :CONNECT-TIMEOUT, not never.
  (%call-with-raw-server
   #'%drain
   (lambda (port)
     (let ((*ws-backend* (make-websocket-driver-backend :connect-timeout 1)))
       (multiple-value-bind (err seconds)
           (%timed (lambda () (ws:connect (format nil "ws://127.0.0.1:~D/" port))))
         (ok (typep err 'ws-timeout-error)
             (format nil "silent upgrade → WS-TIMEOUT-ERROR (~A)" err))
         (ok (%io-timeout-cause-p err)
             (format nil "the io-socket timeout is the cause (~S)"
                     (and (typep err 'ws-driver-timeout-error)
                          (type-of (ws-error-cause err)))))
         (ok (< 0.9 seconds 10)
             (format nil "after the 1 s connect timeout (~,2Fs)" seconds)))))))

(deftest connect-refused-is-a-connection-error-with-cause
  (let ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5))
        (port (let ((l (usocket:socket-listen "127.0.0.1" 0)))
                (prog1 (usocket:get-local-port l) (usocket:socket-close l)))))
    (let ((err (%timed (lambda () (ws:connect (format nil "ws://127.0.0.1:~D/" port))))))
      (ok (typep err 'ws-connection-error)
          (format nil "refused → WS-CONNECTION-ERROR (~A)" err))
      (ok (and (typep err 'ws-driver-connection-error)
               (ws-error-cause err))
          "with the socket condition as cause"))))

(deftest write-to-a-peer-that-stops-reading-is-a-write-timeout
  ;; The server completes the upgrade, then reads nothing: a 16 MB message
  ;; cannot fit in the socket buffers, so the send stalls and ends after
  ;; :WRITE-TIMEOUT without progress.
  (%call-with-raw-server
   (lambda (s)
     (%upgrade-then s (lambda (s)
                        ;; Deaf until the stream is closed at teardown (or 30 s).
                        (loop repeat 600 while (open-stream-p s) do (sleep 0.05)))))
   (lambda (port)
     (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5
                                                         :write-timeout 1))
            (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port)))
            (payload (make-array (* 16 1024 1024) :element-type '(unsigned-byte 8)
                                                  :initial-element 97)))
       (multiple-value-bind (err seconds)
           ;; Keep sending until the deaf peer's buffers are full: Windows
           ;; loopback takes a whole 16 MB message without blocking.
           (%timed (lambda ()
                     (loop repeat 32
                           while (eq :open (ready-state conn))
                           do (ws:send conn payload :type :binary))))
         (ok (typep err 'ws-timeout-error)
             (format nil "deaf peer → WS-TIMEOUT-ERROR (~A)" err))
         (ok (and (%io-timeout-cause-p err)
                  (typep (ws-error-cause err) 'io-socket:io-write-timeout))
             (format nil "an io-write-timeout is the cause (~S)"
                     (and (typep err 'ws-driver-timeout-error)
                          (type-of (ws-error-cause err)))))
         (ok (< seconds 30) (format nil "not forever (~,2Fs)" seconds))
         (ok (eq :closed (ready-state conn)) "the connection is dropped"))
       (ws:close conn)))))

(deftest idle-read-timeout-reports-error-and-closes
  ;; The server completes the upgrade and then sends nothing: with
  ;; :READ-TIMEOUT 1 the reader reports a WS-TIMEOUT-ERROR on :ERROR and the
  ;; connection closes.
  (%call-with-raw-server
   (lambda (s) (%upgrade-then s #'%drain))
   (lambda (port)
     (let* ((*ws-backend* (make-websocket-driver-backend :connect-timeout 5
                                                         :read-timeout 1))
            (lock (bt2:make-lock))
            (errors '())
            (closed nil)
            (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port))))
       (ws:on conn :error (lambda (e) (bt2:with-lock-held (lock) (push e errors))))
       (ws:on conn :close (lambda (&key code reason)
                            (declare (ignore code reason))
                            (setf closed t)))
       (ok (%wait (lambda () (bt2:with-lock-held (lock) errors)) :timeout 10.0)
           "an :ERROR event within 10 s")
       (let ((e (bt2:with-lock-held (lock) (first errors))))
         (ok (and (%io-timeout-cause-p e)
                  (typep (ws-error-cause e) 'io-socket:io-read-timeout))
             (format nil "a WS-TIMEOUT-ERROR caused by io-read-timeout (~A)" e)))
       (ok (%wait (lambda () (and closed (eq :closed (ready-state conn)))) :timeout 5.0)
           "and the connection closes")
       (ws:close conn)))))

(deftest no-read-timeout-keeps-an-idle-connection-open
  ;; Nothing given: an idle connection stays open (unchanged behaviour).
  (%call-with-raw-server
   (lambda (s) (%upgrade-then s #'%drain))
   (lambda (port)
     (let* ((*ws-backend* (make-websocket-driver-backend))
            (errors '())
            (conn (ws:connect (format nil "ws://127.0.0.1:~D/" port))))
       (ws:on conn :error (lambda (e) (push e errors)))
       (sleep 2)
       (ok (null errors) "no :ERROR")
       (ok (eq :open (ready-state conn)) "still open")
       ;; The peer never closes: our close must still stop the reader at once
       ;; (on Windows shutdown(2) does not wake a Winsock select).
       (let ((join-timeouts 0)
             (reader (%reader-thread conn)))
         (handler-bind ((read-thread-join-timeout
                          (lambda (w) (incf join-timeouts) (muffle-warning w))))
           (ws:close conn))
         (ok (zerop join-timeouts) "close stops the reader without a join timeout")
         (ok (%wait (lambda () (not (bt2:thread-alive-p reader))) :timeout 2.0)
             "the reader has exited"))))))

(defun %close-timing (conn)
  "ws:close CONN, its read thread blocked in a read. → (values seconds
join-timeouts reader-exited-p)."
  (let ((join-timeouts 0)
        (reader (%reader-thread conn))
        (start (get-internal-real-time)))
    (handler-bind ((read-thread-join-timeout
                     (lambda (w) (incf join-timeouts) (muffle-warning w))))
      (ws:close conn))
    (values (/ (- (get-internal-real-time) start) internal-time-units-per-second)
            join-timeouts
            (%wait (lambda () (not (bt2:thread-alive-p reader))) :timeout 2.0))))

(deftest close-wakes-a-reader-blocked-without-read-timeout
  ;; io-socket 0.3.0 (io-protocol#12): the reader blocks in its read with no
  ;; timeout and no polling slices; close wakes it with
  ;; DEADLINE-STREAM-SHUTDOWN at once, on every OS (Windows: io-socket's
  ;; loopback wake socket, since shutdown() does not wake select()).
  (%call-with-raw-server
   (lambda (s) (%upgrade-then s #'%drain))
   (lambda (port)
     (let ((*ws-backend* (make-websocket-driver-backend :close-timeout 0)))
       (dotimes (i 5)
         (let ((conn (ws:connect (format nil "ws://127.0.0.1:~D/" port))))
           ;; Let the read thread reach its blocking read.
           (sleep 0.3)
           (multiple-value-bind (seconds join-timeouts exited) (%close-timing conn)
             (ok (< seconds 0.25)
                 (format nil "close ~D returned in ~,3F s" i seconds))
             (ok (zerop join-timeouts) "no join timeout")
             (ok exited "the reader has exited")
             (ok (eq :closed (ready-state conn))))))))))

(deftest per-call-timeouts-override-the-backend
  (%call-with-raw-server
   #'%drain
   (lambda (port)
     (let* ((backend (make-websocket-driver-backend :connect-timeout 60))
            (client (make-ws-client backend)))
       (multiple-value-bind (err seconds)
           (%timed (lambda ()
                     (ws-protocol:connect backend client
                                          (format nil "ws://127.0.0.1:~D/" port)
                                          :connect-timeout 1)))
         (ok (typep err 'ws-timeout-error) (format nil "timeout (~A)" err))
         (ok (< seconds 10) (format nil ":connect-timeout 1 wins (~,2Fs)" seconds)))))))

(deftest wss-handshake-against-a-silent-tls-listener-is-bounded
  ;; A TCP listener that never speaks TLS: cl+ssl's handshake runs on the raw
  ;; descriptor under WITH-IO-DEADLINE of :CONNECT-TIMEOUT.
  #-sbcl (skip "WITH-IO-DEADLINE bounds cl+ssl's waits on SBCL only")
  #+sbcl
  (%call-with-raw-server
   #'%drain
   (lambda (port)
     (let ((*ws-backend* (make-websocket-driver-backend :connect-timeout 1)))
       (multiple-value-bind (err seconds)
           (%timed (lambda ()
                     (ws:connect (format nil "wss://127.0.0.1:~D/" port) :verify nil)))
         (ok (typep err 'ws-timeout-error)
             (format nil "silent TLS peer → WS-TIMEOUT-ERROR (~A)" err))
         (ok (%io-timeout-cause-p err)
             (format nil "the io-socket timeout is the cause (~S)"
                     (and (typep err 'ws-driver-timeout-error)
                          (type-of (ws-error-cause err)))))
         (ok (< 0.9 seconds 10)
             (format nil "after the 1 s connect timeout (~,2Fs)" seconds)))))))

(deftest connect-defaults-bound-the-handshake
  ;; No options: the backend's 30 s default applies to connect and handshake.
  (let ((b (make-websocket-driver-backend)))
    (ok (eql 30 (backend-connect-timeout b)))
    (ok (null (backend-read-timeout b)))
    (ok (null (backend-write-timeout b)))))

(deftest io-timeouts-are-portable-on-every-lisp
  "io-socket turns deadlines into IO-SOCKET:IO-TIMEOUT subclasses; the backend
   classifies them without SBCL-only conditions."
  (dolist (class '(io-socket:io-timeout io-socket:io-read-timeout
                   io-socket:io-write-timeout io-socket:io-connect-timeout))
    (let* ((condition (make-condition class :seconds 1))
           (timeout-error (ws-backend-websocket-driver::%ws-error-for condition "read"))
           (wrapped (handler-case
                        (progn
                          (ws-backend-websocket-driver::%with-io-errors ("read")
                            (error condition))
                          nil)
                      (ws-error (e) e))))
      (ok (typep timeout-error 'ws-driver-timeout-error)
          (format nil "~S is classified as a WebSocket timeout" class))
      (ok (eq condition (ws-error-cause timeout-error)))
      (ok (typep wrapped 'ws-driver-timeout-error)
          (format nil "~S escaping %%with-io-errors is a timeout" class))
      (ok (eq condition (ws-error-cause wrapped))
          (format nil "~S is the cause" class))))
  (let ((condition (make-condition 'io-socket:io-socket-error)))
    (ok (typep (ws-backend-websocket-driver::%ws-error-for condition "connect")
               'ws-driver-connection-error))
    (ok (eq condition
            (ws-error-cause (ws-backend-websocket-driver::%ws-error-for condition "connect"))))))

(deftest ws-error-cause-reads-the-io-condition
  ;; The 0.7.0 alias WS-DRIVER-ERROR-CAUSE is gone in 0.8.0.
  (let* ((original (make-condition 'io-socket:io-timeout :seconds 1))
         (c (ws-backend-websocket-driver::%ws-error-for original "connect")))
    (ok (typep c 'ws-driver-timeout-error))
    (ok (eq original (ws-error-cause c)))
    (ok (null (find-symbol "WS-DRIVER-ERROR-CAUSE" :ws-backend-websocket-driver)))))
