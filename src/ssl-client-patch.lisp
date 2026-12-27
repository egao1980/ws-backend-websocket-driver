(in-package #:ws-backend-websocket-driver)

;;; The client is our subclass of websocket-driver's CLIENT (%WS-CLIENT,
;;; made by CHANGE-CLASS of MAKE-CLIENT's result), with its own
;;; START-CONNECTION, SEND and CLOSE-CONNECTION. websocket-driver's methods
;;; are not redefined: other clients in the image keep them (#34).
;;;
;;; Stock websocket-driver 0.2.0 (`137e313`) frees the per-connect SSL_CTX
;;; as soon as MAKE-SSL-CLIENT-STREAM returns (`:auto-free-p t`) and then
;;; double-closes the SSL stream when CLOSE-CONNECTION kills the read
;;; thread (the thread's unwind-protect calls CLOSE-CONNECTION again).
;;; Against Node/Python TLS that is a NULL deref in libssl (SBCL
;;; "Memory fault at 0x40"). This is fukamachi/websocket-driver#73 / #74,
;;; which never merged. Here the context is freed once the SSL object holds
;;; its own reference to it (#33), and the stream is closed once.
;;;
;;; Stock CLOSE-CONNECTION also closes the socket under the read thread and
;;; then stops it with BT2:DESTROY-THREAD, an asynchronous unwind (#11). The
;;; reader traps on the closed fd (-1); SBCL's INTERNAL-ERROR handler then
;;; mallocs (zstd debug info) and the unwind lands inside malloc. The lock
;;; stays held by a dead thread, and on macOS 26 (xzone malloc) the next
;;; fork or large malloc aborts the process (SIGKILL, exit 137).
;;;
;;; Close here is cooperative: mark the client :CLOSED, shut the socket down
;;; (IO-SOCKET:DEADLINE-STREAM-SHUTDOWN, which wakes a blocked read on every
;;; OS) so the reader reads EOF and returns, wait a bounded time for it, and
;;; let the reader close the stream as the last thing it does. Nothing
;;; terminates or interrupts the reader.

(defparameter +internals+
  '(("WEBSOCKET-DRIVER.WS.CLIENT" "ACCEPT" :function)) ; Sec-WebSocket-Accept to expect
  "(package name kind) of each websocket-driver internal this backend uses. The
way out is egao1980/ws-backend-websocket-driver#35.")

(defun %missing-internals ()
  "The +INTERNALS+ entries the loaded websocket-driver lacks."
  (remove-if (lambda (entry)
               (destructuring-bind (package name kind) entry
                 (let ((symbol (and (find-package package) (find-symbol name package))))
                   (and symbol
                        (ecase kind
                          (:function (fboundp symbol)))))))
             +internals+))

(let ((missing (%missing-internals)))
  (when missing
    (cerror "Load the backend anyway."
            "ws-backend-websocket-driver: this websocket-driver lacks ~
~{~{~A::~A~*~}~^, ~} (tested with websocket-driver 0.2.2)"
            missing)))

(defclass %driver-mixin ()
  ((connection :initarg :connection :initform nil :accessor %driver-connection
               :documentation "The WEBSOCKET-DRIVER-CONNECTION this driver serves.")
   (rsv1-p :initform nil :accessor %driver-rsv1-p
           :documentation "True once permessage-deflate frames (RSV1) are expected."))
  (:documentation "This backend's part of a websocket-driver client or server."))

(defclass %ws-client (%driver-mixin websocket-driver.ws.client:client)
  ((target-url :initarg :target-url :reader %client-url)
   (max-frame-size :initarg :max-frame-size :initform +default-max-message-size+
                   :reader %client-max-frame-size)
   (link :initform nil :accessor %client-link)
   (read-thread :initform nil :accessor %driver-read-thread)
   (handshake-headers :initform nil :accessor %driver-handshake-headers
                      :documentation "The opening handshake's response headers."))
  (:documentation "The websocket-driver client CONNECT makes (CHANGE-CLASS of
WEBSOCKET-DRIVER:MAKE-CLIENT's result)."))

(defvar *read-thread-join-timeout* 5
  "Seconds a websocket client's CLOSE-CONNECTION waits for the read thread
to exit after shutting the socket down. The thread is never killed: past
this, READ-THREAD-JOIN-TIMEOUT is signalled with WARN, close returns, and
the thread closes the socket itself when its current handler returns.")

(define-condition read-thread-join-timeout (warning)
  ((thread :initarg :thread :reader read-thread-join-timeout-thread)
   (timeout :initarg :timeout :reader read-thread-join-timeout-seconds))
  (:report
   (lambda (condition stream)
     (format stream "websocket client read thread ~A did not exit within ~A s ~
                     of close (a :message or other handler is still running). ~
                     It was left running and closes the socket when it returns."
             (read-thread-join-timeout-thread condition)
             (read-thread-join-timeout-seconds condition)))))

;;; Close bookkeeping for one client. STREAM-CLOSED-P and READER are only
;;; changed under LOCK, which makes the stream close exactly once and never
;;; while the reader may be reading it: while READER is :RUNNING only the
;;; reader closes the stream.
(defstruct (%client-link (:constructor %make-client-link
                                       (raw &key bare-tls-p read-timeout write-timeout
                                            max-frame-size))
                         (:conc-name %link-))
  ;; The IO-SOCKET:DEADLINE-STREAM under the client's stream (the stream
  ;; itself for ws://, under the TLS stream for wss://).
  (raw nil :read-only t)
  ;; wss:// over cl+ssl's own stream (no io-socket/tls: Lisps other than
  ;; SBCL). On SBCL the TLS stream is an IO-SOCKET:TLS-STREAM, bounded by
  ;; RAW's idle windows like ws://.
  (bare-tls-p nil :read-only t)
  (read-timeout nil :read-only t)
  (write-timeout nil :read-only t)
  ;; Frames declaring a longer payload are refused before allocation (#30).
  (max-frame-size nil :read-only t)
  ;; A write timed out: the connection is reset on close, never flushed.
  (failed-p nil)
  (lock (bt2:make-lock :name "websocket client close") :read-only t)
  (exit (bt2:make-condition-variable :name "websocket client read thread exit")
        :read-only t)
  (reader :idle :type (member :idle :running :exited))
  (thread nil)
  (stream-closed-p nil))

(defun %register-client-link (client raw &rest keys
                              &key bare-tls-p read-timeout write-timeout max-frame-size)
  (declare (ignore bare-tls-p read-timeout write-timeout max-frame-size))
  (setf (%client-link client) (apply #'%make-client-link raw keys)))

(defun %close-transport (link stream)
  "Close STREAM (the client's stream; NIL before the handshake made one) and
LINK's deadline-stream under it: flushed within one second, or reset
(:ABORT) when a write failed or the flush does. An IO-SOCKET:TLS-STREAM
closes the deadline-stream itself; cl+ssl's own stream does not close a
descriptor it did not open, so there the deadline-stream is closed on its own."
  (let ((raw (%link-raw link)))
    (flet ((close-bounded (s)
             (if (%link-failed-p link)
                 (close s :abort t)
                 ;; A flush that fails or runs past a second resets instead.
                 (handler-case (io-socket:with-io-deadline (1) (close s))
                   (error ()
                     (close s :abort t))))))
      (if (%wrapped-tls-p stream)
          (close-bounded stream)
          (unwind-protect
               (when (and stream (not (eq stream raw)))
                 ;; The connection is being dropped: TLS shutdown errors are moot.
                 (handler-case (close stream :abort t)
                   (error () nil)))
            (when raw
              (close-bounded raw)))))))

(defun %wrapped-tls-p (stream)
  "True when STREAM is an IO-SOCKET:TLS-STREAM (io-socket/tls, SBCL only)."
  (declare (ignorable stream))
  #+sbcl (typep stream 'io-socket:tls-stream)
  #-sbcl nil)

(defun %reader-enter (link client)
  "Called first on the read thread. False when CLIENT is already closed,
so the thread never touches a stream another thread may have closed."
  (bt2:with-lock-held ((%link-lock link))
    (unless (eq (wsd:ready-state client) :closed)
      (setf (%link-reader link) :running
            (%link-thread link) (bt2:current-thread))
      t)))

(defun %reader-exit (link stream)
  "Called last on the read thread: close STREAM (once), then wake closers."
  (let ((close-p nil))
    (bt2:with-lock-held ((%link-lock link))
      (unless (%link-stream-closed-p link)
        (setf (%link-stream-closed-p link) t
              close-p t)))
    (unwind-protect
         (when close-p
           ;; :ABORT — the socket may be shut down: no flush, no TLS close_notify.
           (%close-transport link stream))
      (bt2:with-lock-held ((%link-lock link))
        (setf (%link-reader link) :exited
              (%link-thread link) nil)
        (bt2:condition-broadcast (%link-exit link))))))

(defun %await-reader-exit (link timeout)
  "Wait up to TIMEOUT seconds for the read thread to exit. True if it did."
  (let ((deadline (+ (get-internal-real-time)
                     (round (* timeout internal-time-units-per-second)))))
    (bt2:with-lock-held ((%link-lock link))
      (loop until (eq (%link-reader link) :exited)
            do (let ((left (/ (- deadline (get-internal-real-time))
                              internal-time-units-per-second)))
                 (when (<= left 0)
                   (return nil))
                 (bt2:condition-wait (%link-exit link) (%link-lock link)
                                     :timeout left))
            finally (return t)))))

(defun %close-linked-client (link client)
  "Close CLIENT cooperatively. False when it was already closed."
  (let ((thread nil)
        (action nil))
    (bt2:with-lock-held ((%link-lock link))
      (when (eq (wsd:ready-state client) :closed)
        (return-from %close-linked-client nil))
      ;; 1. Mark it closed: the reader stops after the frame in hand.
      (setf (wsd:ready-state client) :closed)
      (setf thread (%link-thread link)
            action
            (cond
              ;; No reader runs: nobody else uses the stream.
              ((not (eq (%link-reader link) :running))
               (unless (%link-stream-closed-p link)
                 (setf (%link-stream-closed-p link) t)
                 :close-stream))
              ;; Called on the read thread (peer EOF, or a handler closed):
              ;; it closes the stream on its way out.
              ((eq thread (bt2:current-thread))
               nil)
              ;; 2. Wake the reader: its blocked read returns end of file
              ;; (io-socket wakes it on every OS, Windows included). Under
              ;; LOCK, so the descriptor is still open.
              (t
               (io-socket:deadline-stream-shutdown (%link-raw link))
               :await-reader))))
    (ecase action
      ((nil))
      (:close-stream
       (%close-transport link (ignore-errors (wsd:socket client))))
      ;; 3. Bounded join; 4. the reader closes the stream before it exits.
      (:await-reader
       (let ((timeout *read-thread-join-timeout*))
         (unless (%await-reader-exit link timeout)
           (warn 'read-thread-join-timeout :thread thread :timeout timeout)))))
    t))

(defun %close-handshake (client reason code timeout)
  "A client-initiated close (RFC 6455 7.1.2, #39): send a Close frame with
CODE, then wait up to TIMEOUT seconds for the peer's Close, which the read
thread answers by closing CLIENT and exiting. Nothing to do unless CLIENT is
:OPEN. No wait with TIMEOUT NIL or 0, or on the read thread itself (a
handler that closes). The caller then drops what is left."
  (let ((link (%client-link client)))
    (when (and link (eq (wsd:ready-state client) :open))
      ;; :CLOSING first, so a quick reply is taken as the answer.
      (setf (wsd:ready-state client) :closing)
      (handler-case
          (websocket-driver.ws.base:send client (or reason "") :type :close
                                                               :code (or code 1000))
        (error ()
          (return-from %close-handshake)))
      (when (and timeout (plusp timeout)
                 (not (eq (bt2:current-thread) (%driver-read-thread client))))
        (%await-reader-exit link timeout)))))

(defun %abandon-start (link stream)
  "START-CONNECTION failed before the read thread started: release the socket
(reset: the handshake is broken off)."
  (let ((close-p nil))
    (bt2:with-lock-held ((%link-lock link))
      (unless (%link-stream-closed-p link)
        (setf (%link-stream-closed-p link) t
              (%link-failed-p link) t
              close-p t)))
    (when close-p
      (%close-transport link stream))))

;;; Frame I/O for the read thread and SEND, bounded by the link's timeouts.

(defun %read-frame (link stream)
  "The next frame from STREAM, or NIL at end of file, a transport failure or
once the client is closed (CLOSE-CONNECTION shuts LINK's deadline-stream
down, which wakes the blocked read with end of file). The deadline-stream's
idle read window bounds it, over ws:// and over an IO-SOCKET:TLS-STREAM; over
cl+ssl's own stream (not SBCL) the whole frame runs under WITH-IO-DEADLINE of
the read timeout. A timeout (an IO-SOCKET:IO-TIMEOUT) or a frame over LINK's
max-frame-size (WS-DRIVER-MESSAGE-TOO-LARGE) is returned as the second value."
  (let ((max (%link-max-frame-size link)))
    (handler-case
        (if (%link-bare-tls-p link)
            (%call-with-optional-deadline
             (%link-read-timeout link)
             (lambda () (%read-frame-octets stream max)))
            (%read-frame-octets stream max))
      (io-socket:io-timeout (e)
        (values nil (%as-io-timeout e 'io-socket:io-read-timeout
                                    (%link-read-timeout link))))
      (ws-driver-message-too-large (e)
        (values nil e))
      ;; A reset, our own shutdown or a closed stream: end of the connection,
      ;; as websocket-driver's own reader treats it.
      (error () nil))))

(defun %write-frame (link stream frame)
  "Write FRAME (octets) to STREAM and flush it. Over ws:// and an
IO-SOCKET:TLS-STREAM the deadline-stream's idle write window bounds it; over
cl+ssl's own stream (not SBCL) each 64 KiB and the flush run under
WITH-IO-DEADLINE of the write timeout."
  (let ((seconds (and (%link-bare-tls-p link) (%link-write-timeout link)))
        (length (length frame)))
    (if seconds
        (progn
          (loop for start from 0 below length by 65536
                do (let ((start start))
                     (io-socket:with-io-deadline (seconds)
                       (write-sequence frame stream
                                       :start start
                                       :end (min length (+ start 65536))))))
          (io-socket:with-io-deadline (seconds) (force-output stream)))
        (progn
          (write-sequence frame stream)
          (force-output stream)))))

(defun %write-failed (client condition)
  "A write to CLIENT failed with CONDITION (not a timeout): close it. Inside a
caller's send (*SENDING*) that is WS-CONNECTION-CLOSED with CONDITION as
cause (#24); frames the driver writes itself (pong, close) stay quiet."
  (ignore-errors (wsd:close-connection client))
  (when *sending*
    (error 'ws-connection-closed :connection (car *sending*)
                                 :operation (cdr *sending*)
                                 :message "the write failed"
                                 :cause condition)))

(defun %send-frame (client frame)
  "SEND's write. An io-socket timeout drops the connection (reset) and is
signalled again as an IO-SOCKET:IO-TIMEOUT; any other error closes the
connection, quietly for the driver's own frames, as WS-CONNECTION-CLOSED in a
caller's send (%WRITE-FAILED)."
  (let ((link (%client-link client))
        (stream (wsd:socket client)))
    (if (null link)
        ;; Opened before this file loaded.
        (handler-case (progn (write-sequence frame stream) (force-output stream))
          (error (e) (%write-failed client e)))
        (handler-case (%write-frame link stream frame)
          (io-socket:io-timeout (e)
            (let ((timeout (%as-io-timeout e 'io-socket:io-write-timeout
                                           (%link-write-timeout link))))
              (setf (%link-failed-p link) t)
              (ignore-errors (wsd:close-connection client))
              (error timeout)))
          (error (e)
            (%write-failed client e))))))

(defun %report-io-timeout (client timeout what)
  "Emit :ERROR on CLIENT with the WS-DRIVER-TIMEOUT-ERROR for TIMEOUT."
  (ignore-errors
    (event-emitter:emit :error client (%ws-error-for timeout what))))

(defun %parse-frame (client frame)
  "Hand FRAME to CLIENT's parser. True to go on reading; NIL once a write
from the parser (a pong) timed out, which is reported as :ERROR."
  (handler-case (progn (websocket-driver.ws.base:parse client frame) t)
    (io-socket:io-timeout (e)
      (%report-io-timeout client e "write")
      nil)))

(defun %fail-driver (driver condition code)
  "Fail DRIVER's connection (RFC 6455 7.1.7): emit CONDITION as :ERROR, send
a close frame with CODE (1009 too large, 1007 bad payload data) and close."
  (let ((reason (if (eql code 1009) "message too big" "invalid payload data")))
    (ignore-errors (event-emitter:emit :error driver condition))
    (when (typep driver '%ws-client)
      ;; Our client's close sends no close frame of its own.
      (ignore-errors
        (websocket-driver.ws.base:send driver reason :type :close :code code)))
    (ignore-errors (websocket-driver.ws.base:close-connection driver reason code))))

(defun %report-read-failure (client condition)
  "The read thread stops on CONDITION, from %READ-FRAME: report it."
  (if (typep condition 'ws-driver-message-too-large)
      (%fail-driver client condition 1009)
      (%report-io-timeout client condition "read")))

(defun %read-handshake-head (stream &optional (limit 65536))
  "The opening handshake's response head from STREAM: octets through CR LF
CR LF. End of file first, or more than LIMIT octets, is an error."
  (let ((head (make-array 512 :element-type '(unsigned-byte 8)
                              :adjustable t :fill-pointer 0)))
    (loop
      (let ((byte (read-byte stream nil nil))
            (n (fill-pointer head)))
        (cond ((null byte)
               (error "Error during WebSocket handshake:~%  end of file in the response"))
              ((>= n limit)
               (error "Error during WebSocket handshake:~%  response head over ~D octets"
                      limit)))
        (vector-push-extend byte head)
        (when (and (>= n 3)
                   (= byte 10)
                   (= (aref head (- n 1)) 13)
                   (= (aref head (- n 2)) 10)
                   (= (aref head (- n 3)) 13))
          (return (coerce head '(simple-array (unsigned-byte 8) (*)))))))))

(defconstant +max-answer-octets+ 4096
  "What is kept of the text of a refused handshake.")

(defconstant +answer-patience+ 2
  "Seconds for the text of a refused handshake to arrive.")

(defun %refuse-handshake (stream status headers parser body done-p)
  "Signal WS-DRIVER-HANDSHAKE-ERROR for a server that answered with STATUS and HEADERS. The
start of its text is read from STREAM: PARSER, which has the head already, collects octets
in BODY, and DONE-P tells that the answer is complete."
  (let ((octet (make-array 1 :element-type '(unsigned-byte 8)))
        ;; Text up to the end of the connection, which fast-http takes for none.
        (unbounded-p (not (or (gethash "content-length" headers)
                              (gethash "transfer-encoding" headers)))))
    ;; The status is known: an answer that breaks off or stalls is kept as far as it came.
    (ignore-errors
      (io-socket:with-io-deadline (+answer-patience+)
        (loop repeat (* 2 +max-answer-octets+)
              until (or (>= (length body) +max-answer-octets+)
                        (and (not unbounded-p) (funcall done-p)))
              do (setf (aref octet 0) (read-byte stream))
                 (if unbounded-p
                     (vector-push-extend (aref octet 0) body)
                     (funcall parser octet))))))
  (error 'ws-driver-handshake-error
         :message "the server refused the WebSocket handshake"
         :status status
         :answer (when (plusp (length body))
                   (babel:octets-to-string (coerce body '(simple-array (unsigned-byte 8) (*)))
                                           :encoding :utf-8 :errorp nil))))

(defmethod websocket-driver.ws.base:start-connection ((client %ws-client)
                                                      &key (verify t) (ca-path nil))
  (unless (eq (wsd:ready-state client) :connecting)
    (return-from websocket-driver.ws.base:start-connection))
  (flet ((fail-handshake (format-control &rest format-arguments)
           (error (format nil "Error during WebSocket handshake:~%  ~A"
                          (apply #'format nil format-control format-arguments)))))
    (let* ((uri (quri:uri (%client-url client)))
           (secure (cond ((string-equal (quri:uri-scheme uri) "ws")
                          nil)
                         ((string-equal (quri:uri-scheme uri) "wss")
                          t)
                         (t (error "Invalid URI scheme: ~S" (quri:uri-scheme uri)))))
           (http (fast-http:make-http-response))
           (refused nil)
           (answered nil)
           (answer (make-array 256 :element-type '(unsigned-byte 8)
                                   :adjustable t :fill-pointer 0))
           (http-parser
             (fast-http:make-parser
              http
              :first-line-callback
              (lambda ()
                (setf refused (/= (fast-http:http-status http) 101)))
              :header-callback
              (lambda (headers)
                ;; Kept for CONNECT's permessage-deflate check (#34).
                (setf (%driver-handshake-headers client) headers)
                (unless refused
                  (let ((upgrade (gethash "upgrade" headers)))
                    (cond
                      ((null upgrade)
                       (fail-handshake "'Upgrade' header is missing"))
                      ((not (string-equal upgrade "websocket"))
                       (fail-handshake "'Upgrade' header value is not 'WebSocket'"))))
                  (let ((connection (gethash "connection" headers)))
                    (cond
                      ((null connection)
                       (fail-handshake "'Connection' header is missing"))
                      ((not (string-equal connection "upgrade"))
                       (fail-handshake "'Connection' header value is not 'Upgrade'"))))
                  (unless (string= (websocket-driver.ws.client::accept client)
                                   (gethash "sec-websocket-accept" headers ""))
                    (fail-handshake "Sec-WebSocket-Accept mismatch"))
                  (let ((protocol (gethash "sec-websocket-protocol" headers)))
                    (when (websocket-driver.ws.base:accept-protocols client)
                      (unless (and protocol
                                   (find protocol (websocket-driver.ws.base:accept-protocols client)
                                         :test #'string=))
                        (fail-handshake "Sec-WebSocket-Protocol mismatch"))
                      (setf (websocket-driver.ws.base:protocol client) protocol)))))
              :body-callback
              (lambda (data start end)
                (loop for i from start below end
                      do (vector-push-extend (aref data i) answer)))
              :finish-callback
              (lambda () (setf answered t))))
           (connect-timeout *connect-timeout*)
           (read-timeout *read-timeout*)
           (write-timeout *write-timeout*)
           ;; io-socket (egao1980/io-protocol#7): a non-blocking socket whose
           ;; every wait is bounded, on every OS. CONNECT-TIMEOUT bounds the
           ;; connect here and the opening handshake below.
           (raw (io-socket:socket-connect (quri:uri-host uri) (quri:uri-port uri)
                                          :connect-timeout connect-timeout
                                          :read-timeout read-timeout
                                          :write-timeout write-timeout))
           ;; CLOSE-CONNECTION shuts RAW down to wake the read thread (#11).
           (link (%register-client-link
                  client raw
                  ;; io-socket/tls is SBCL only: elsewhere wss:// reads and
                  ;; writes cl+ssl's own stream.
                  :bare-tls-p #+sbcl nil #-sbcl secure
                  :read-timeout read-timeout :write-timeout write-timeout
                  :max-frame-size (%client-max-frame-size client)))
           (stream nil)
           (started nil))
      (unwind-protect
           (progn
             (%call-with-optional-deadline
              connect-timeout
              (lambda ()
                (setf stream
                      (if secure
                          #+websocket-driver-no-ssl
                          (error "SSL not supported. Remove :websocket-driver-no-ssl from *features* to enable SSL.")
                          #-websocket-driver-no-ssl
                          (progn
                            (cl+ssl:ensure-initialized)
                            (setf (cl+ssl:ssl-check-verify-p) t)
                            (let ((ctx (cl+ssl:make-context :verify-mode (if verify
                                                                             cl+ssl:+ssl-verify-peer+
                                                                             cl+ssl:+ssl-verify-none+)
                                                            :verify-location (if ca-path
                                                                                 (uiop:native-namestring ca-path)
                                                                                 :default))))
                              ;; SBCL: cl+ssl's handshake runs over the raw (non-blocking)
                              ;; descriptor, then IO-SOCKET:WRAP-TLS makes a stream the read
                              ;; thread and senders may share, bounded by RAW's timeouts
                              ;; (io-protocol#12). Elsewhere: cl+ssl over the usocket's stream.
                              ;; The SSL object holds its own reference to CTX (SSL_new),
                              ;; so ours is freed once the stream is made or has failed (#33).
                              (unwind-protect
                                   (let ((ssl (cl+ssl:with-global-context (ctx)
                                                (cl+ssl:make-ssl-client-stream
                                                 #+sbcl (io-socket:deadline-stream-fd raw)
                                                 #-sbcl (usocket:socket-stream
                                                         (io-socket:deadline-stream-socket raw))
                                                 :hostname (quri:uri-host uri)
                                                 :verify (if verify :optional nil)))))
                                     #+sbcl (io-socket:wrap-tls ssl raw)
                                     #-sbcl ssl)
                                (cl+ssl:ssl-ctx-free ctx))))
                          raw))
                (setf (wsd:socket client) stream)
                (websocket-driver.ws.base:send-handshake-request client)
                (funcall http-parser (%read-handshake-head stream))
                (when refused
                  (%refuse-handshake stream (fast-http:http-status http)
                                     (%driver-handshake-headers client)
                                     http-parser answer (lambda () answered)))))
             (websocket-driver.ws.base:open-connection client)
             (let ((stream stream))
               (setf (%driver-read-thread client)
                     (bt2:make-thread
                      (lambda ()
                        (unwind-protect
                             (when (%reader-enter link client)
                               ;; Stop at EOF, or once the client is :CLOSED: the
                               ;; last frame may be cut short by shutdown(2).
                               (loop
                                 (multiple-value-bind (frame failure)
                                     (%read-frame link stream)
                                   (when (eq (wsd:ready-state client) :closed)
                                     (return))
                                   (when failure
                                     ;; :READ-TIMEOUT passed with no octet (or frame,
                                     ;; over TLS), or a frame over :MAX-FRAME-SIZE:
                                     ;; report it, then close below.
                                     (%report-read-failure client failure)
                                     (return))
                                   (unless (and frame
                                                (%parse-frame client frame)
                                                ;; A handler or a failed message may have closed it.
                                                (not (eq (wsd:ready-state client) :closed)))
                                     (return)))))
                          ;; EOF from the peer: close from this side. A no-op
                          ;; when CLOSE-CONNECTION already ran on another thread.
                          (unwind-protect (wsd:close-connection client)
                            (%reader-exit link stream))))
                      :name "websocket client read thread"
                      :initial-bindings `((*standard-output* . ,*standard-output*)
                                          (*error-output* . ,*error-output*)))))
             (setf started t))
        (unless started
          ;; Connect or handshake failed or timed out: reset the connection.
          (%abandon-start link stream)))
      client)))

(defmethod websocket-driver.ws.base:send ((client %ws-client) data
                                          &key start end type code callback)
  ;; Stock SEND closes the connection on any write error and returns. Here a
  ;; write that runs past :WRITE-TIMEOUT also drops the connection but is
  ;; signalled (IO-SOCKET:IO-TIMEOUT), so the caller learns of it.
  (let ((frame (fast-websocket:compose-frame data
                                             :start start
                                             :end end
                                             :type type
                                             :code code
                                             :masking t)))
    (%send-frame client frame)
    (when callback
      (funcall callback))))

(defmethod websocket-driver.ws.base:close-connection ((client %ws-client)
                                                      &optional reason code)
  (let ((link (%client-link client)))
    (when (if link
              (%close-linked-client link client)
              ;; No connection was started: nothing to stop.
              (unless (eq (wsd:ready-state client) :closed)
                (setf (wsd:ready-state client) :closed)
                t))
      (setf (%driver-read-thread client) nil)
      (event-emitter:emit :close client :code code :reason reason)
      t)))
