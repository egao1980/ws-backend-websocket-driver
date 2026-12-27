(in-package #:ws-backend-websocket-driver)

;;; Bounded client I/O over io-socket (egao1980/io-protocol#7).
;;;
;;; The client's TCP connection is an IO-SOCKET:DEADLINE-STREAM on every OS.
;;; :CONNECT-TIMEOUT bounds the TCP connect and, as one WITH-IO-DEADLINE, the
;;; opening handshake (TLS and the HTTP Upgrade). :READ-TIMEOUT and
;;; :WRITE-TIMEOUT are the stream's idle windows after that, over ws:// and,
;;; on SBCL, over wss:// too (cl+ssl wrapped in an IO-SOCKET:TLS-STREAM,
;;; io-socket/tls). On other Lisps wss:// uses cl+ssl's own stream, so each
;;; frame read (and each 64 KiB of a frame written) runs under
;;; WITH-IO-DEADLINE of the same length instead.

(defvar *connect-timeout* 30
  "Seconds for the TCP connect and for the opening handshake, or NIL. The
backend binds it around START-CONNECTION from its :CONNECT-TIMEOUT.")

(defvar *read-timeout* nil
  "Idle read window in seconds after the handshake, or NIL (none).")

(defvar *write-timeout* nil
  "Idle write window in seconds after the handshake, or NIL (none).")

(defconstant +default-max-message-size+ (* 16 1024 1024)
  "Default :MAX-FRAME-SIZE and :MAX-MESSAGE-SIZE of a backend: 16 MiB.")

(defvar *sending* nil
  "(CONNECTION . OPERATION) while a caller's SEND-TEXT, SEND-BINARY or PING
writes, else NIL. A failed write then signals WS-CONNECTION-CLOSED (#24).")

(define-condition ws-driver-timeout-error (ws-timeout-error) ()
  (:documentation "A connect, opening handshake, read or write ran past its
timeout. WS-ERROR-CAUSE (ws-protocol 0.5.0) is the io-socket condition (an
IO-SOCKET:IO-TIMEOUT)."))

(define-condition ws-driver-connection-error (ws-connection-error) ()
  (:documentation "The connection could not be made or was lost.
WS-ERROR-CAUSE (ws-protocol 0.5.0) is the underlying condition: io-socket,
usocket, cl+ssl or the handshake check that failed."))

(define-condition ws-driver-handshake-error (ws-protocol:ws-handshake-error
                                             ws-driver-connection-error)
  ()
  (:documentation "The server answered the opening handshake with another status than
101. WS-HANDSHAKE-ERROR-STATUS and WS-HANDSHAKE-ERROR-ANSWER (ws-protocol 0.10.0) are its
status and the start of its text."))

(define-condition ws-driver-message-too-large (ws-protocol-error)
  ((size :initarg :size :initform nil :reader ws-driver-message-too-large-size)
   (limit :initarg :limit :initform nil :reader ws-driver-message-too-large-limit))
  (:documentation "A frame or message from the peer is over the backend's
:MAX-FRAME-SIZE or :MAX-MESSAGE-SIZE (#30, #31). It arrives as the :ERROR
event and the connection closes with 1009. SIZE is the length the frame
declared, or NIL for an inflated message (inflating stops past LIMIT); the
CAUSE of the latter is the COMPRESSION-PROTOCOL:COMPRESSION-LIMIT-EXCEEDED."))

(defun %timeout-condition-p (condition)
  "True for an io-socket timeout. WITH-IO-DEADLINE turns the implementation's
deadline condition into an IO-SOCKET:IO-TIMEOUT on every Lisp."
  (typep condition 'io-socket:io-timeout))

(defun %as-io-timeout (condition class seconds)
  "CONDITION as an IO-SOCKET:IO-TIMEOUT: itself when it is one, else a new
CLASS (an IO-TIMEOUT subclass) of SECONDS."
  (if (typep condition 'io-socket:io-timeout)
      condition
      (make-condition class :seconds seconds)))

(defun %ws-error-for (condition what)
  "The ws-protocol condition for CONDITION during WHAT (a string such as
\"connect\" or \"send\"), CONDITION as its cause."
  (cond ((typep condition 'ws-driver-handshake-error) condition)
        ((%timeout-condition-p condition)
         (make-condition 'ws-driver-timeout-error
                         :message (format nil "WebSocket ~A timed out: ~A" what condition)
                         :cause condition))
        (t
         (make-condition 'ws-driver-connection-error
                         :message (format nil "WebSocket ~A failed: ~A" what condition)
                         :cause condition))))

(defmacro %with-io-errors ((what) &body body)
  "Run BODY; an io-socket timeout or socket error escaping it becomes
WS-DRIVER-TIMEOUT-ERROR or WS-DRIVER-CONNECTION-ERROR with it as cause."
  `(handler-case (progn ,@body)
     ((or io-socket:io-timeout io-socket:io-socket-error) (e)
       (error (%ws-error-for e ,what)))))

(defun %call-with-optional-deadline (seconds thunk)
  "Call THUNK under IO-SOCKET:WITH-IO-DEADLINE of SECONDS, or plainly when NIL."
  (if seconds
      (io-socket:with-io-deadline (seconds) (funcall thunk))
      (funcall thunk)))

(defun %read-frame-octets (stream &optional max-frame-size first)
  "One WebSocket frame from STREAM as octets (header included, the shape
websocket-driver's parser takes), or NIL at end of file. Unlike
READ-WEBSOCKET-FRAME it lets I/O conditions through, so a timeout is seen.
A payload length over MAX-FRAME-SIZE (when given) is WS-DRIVER-MESSAGE-TOO-LARGE,
signalled before anything is allocated for it (#30). The payload is read in
chunks into a buffer that grows with what arrives, so a peer that declares a
large frame and trickles it holds no more memory than it sent."
  (let ((head (make-array 2 :element-type '(unsigned-byte 8))))
    (when first (setf (aref head 0) first)) ; read already
    (when (< (read-sequence head stream :start (if first 1 0)) 2)
      (return-from %read-frame-octets nil))
    (let* ((length (ldb (byte 7 0) (aref head 1)))
           (ext (case length (126 2) (127 8) (t 0)))
           (ext-buf (make-array ext :element-type '(unsigned-byte 8))))
      (when (plusp ext)
        (when (< (read-sequence ext-buf stream) ext)
          (return-from %read-frame-octets nil))
        (setf length (reduce (lambda (acc octet) (+ (ash acc 8) octet)) ext-buf
                             :initial-value 0)))
      (when (and max-frame-size (> length max-frame-size))
        (error 'ws-driver-message-too-large
               :size length :limit max-frame-size
               :message (format nil "the peer's frame of ~:D octets is over the ~
                                     limit of ~:D" length max-frame-size)))
      (when (logbitp 7 (aref head 1))
        (incf length 4))
      (let* ((start (+ 2 ext))
             (total (+ start length))
             (frame (make-array (min total (+ start 65536))
                                :element-type '(unsigned-byte 8)))
             (filled start))
        (replace frame head)
        (replace frame ext-buf :start1 2)
        (loop while (< filled total)
              do (when (= filled (length frame))
                   (let ((bigger (make-array (min total (* 2 (length frame)))
                                             :element-type '(unsigned-byte 8))))
                     (replace bigger frame)
                     (setf frame bigger)))
                 (setf filled (read-sequence frame stream :start filled))
                 (when (< filled (length frame))
                   (return-from %read-frame-octets nil)))
        frame))))
