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

(define-condition ws-driver-timeout-error (ws-timeout-error) ()
  (:documentation "A connect, opening handshake, read or write ran past its
timeout. WS-ERROR-CAUSE (ws-protocol 0.5.0) is the io-socket condition (an
IO-SOCKET:IO-TIMEOUT)."))

(define-condition ws-driver-connection-error (ws-connection-error) ()
  (:documentation "The connection could not be made or was lost.
WS-ERROR-CAUSE (ws-protocol 0.5.0) is the underlying condition: io-socket,
usocket, cl+ssl or the handshake check that failed."))

(defun ws-driver-error-cause (condition)
  "Deprecated since 0.7.0, removed in 0.8.0: use WS-PROTOCOL:WS-ERROR-CAUSE.
The cause of CONDITION, a WS-ERROR."
  (ws-error-cause condition))

(defun %timeout-condition-p (condition)
  "True for an io-socket timeout, and on SBCL for a bare SB-SYS:DEADLINE-TIMEOUT
that WITH-IO-DEADLINE did not translate (egao1980/io-protocol#10)."
  (or (typep condition 'io-socket:io-timeout)
      #+sbcl (typep condition 'sb-sys:deadline-timeout)))

(defun %as-io-timeout (condition class seconds)
  "CONDITION as an IO-SOCKET:IO-TIMEOUT: itself when it is one, else a new
CLASS (an IO-TIMEOUT subclass) of SECONDS."
  (if (typep condition 'io-socket:io-timeout)
      condition
      (make-condition class :seconds seconds)))

(defun %ws-error-for (condition what)
  "The ws-protocol condition for CONDITION during WHAT (a string such as
\"connect\" or \"send\"), CONDITION as its cause."
  (if (%timeout-condition-p condition)
      (make-condition 'ws-driver-timeout-error
                      :message (format nil "WebSocket ~A timed out: ~A" what condition)
                      :cause condition)
      (make-condition 'ws-driver-connection-error
                      :message (format nil "WebSocket ~A failed: ~A" what condition)
                      :cause condition)))

(defmacro %with-io-errors ((what) &body body)
  "Run BODY; an io-socket timeout or socket error escaping it becomes
WS-DRIVER-TIMEOUT-ERROR or WS-DRIVER-CONNECTION-ERROR with it as cause."
  `(handler-case (progn ,@body)
     ((or io-socket:io-timeout io-socket:io-socket-error
          #+sbcl sb-sys:deadline-timeout)
         (e)
       (error (%ws-error-for e ,what)))))

(defun %call-with-optional-deadline (seconds thunk)
  "Call THUNK under IO-SOCKET:WITH-IO-DEADLINE of SECONDS, or plainly when NIL."
  (if seconds
      (io-socket:with-io-deadline (seconds) (funcall thunk))
      (funcall thunk)))

(defun %read-frame-octets (stream)
  "One WebSocket frame from STREAM as octets (header included, the shape
websocket-driver's parser takes), or NIL at end of file. Unlike
READ-WEBSOCKET-FRAME it lets I/O conditions through, so a timeout is seen."
  (let ((head (make-array 2 :element-type '(unsigned-byte 8))))
    (when (< (read-sequence head stream) 2)
      (return-from %read-frame-octets nil))
    (let* ((length (ldb (byte 7 0) (aref head 1)))
           (ext (case length (126 2) (127 8) (t 0)))
           (ext-buf (make-array ext :element-type '(unsigned-byte 8))))
      (when (plusp ext)
        (when (< (read-sequence ext-buf stream) ext)
          (return-from %read-frame-octets nil))
        (setf length (reduce (lambda (acc octet) (+ (ash acc 8) octet)) ext-buf
                             :initial-value 0)))
      (when (logbitp 7 (aref head 1))
        (incf length 4))
      (let* ((start (+ 2 ext))
             (frame (make-array (+ start length) :element-type '(unsigned-byte 8))))
        (replace frame head)
        (replace frame ext-buf :start1 2)
        (when (< (read-sequence frame stream :start start) (length frame))
          (return-from %read-frame-octets nil))
        frame))))
