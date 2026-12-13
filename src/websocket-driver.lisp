(in-package #:ws-backend-websocket-driver)

;;; Thin wrap of websocket-driver-client (brief § Backend plan).

(defclass websocket-driver-backend (ws-backend)
  ((connect-timeout :initarg :connect-timeout :initform 30
                    :accessor backend-connect-timeout
                    :type (or null (real 0))
                    :documentation "Seconds for the TCP connect, and again for the
opening handshake (TLS and the HTTP Upgrade), or NIL for no bound.")
   (read-timeout :initarg :read-timeout :initform nil
                 :accessor backend-read-timeout
                 :type (or null (real 0))
                 :documentation "Idle read window after the handshake, in seconds,
or NIL (wait for frames forever).")
   (write-timeout :initarg :write-timeout :initform nil
                  :accessor backend-write-timeout
                  :type (or null (real 0))
                  :documentation "Idle write window after the handshake, in seconds,
or NIL (a send waits as long as the peer takes)."))
  (:default-initargs :name "websocket-driver"))

(defun make-websocket-driver-backend (&key (connect-timeout 30) read-timeout write-timeout)
  "A websocket-driver backend. CONNECT-TIMEOUT (default 30 s) bounds the TCP
connect and the opening handshake; READ-TIMEOUT and WRITE-TIMEOUT (default
NIL, no bound) are idle windows for the open connection. Seconds or NIL."
  (check-type connect-timeout (or null (real 0)))
  (check-type read-timeout (or null (real 0)))
  (check-type write-timeout (or null (real 0)))
  (make-instance 'websocket-driver-backend
                 :connect-timeout connect-timeout
                 :read-timeout read-timeout
                 :write-timeout write-timeout))

(defmethod backend-ws-transports ((backend websocket-driver-backend))
  "RFC 6455 HTTP/1.1 Upgrade only (driver does not speak RFC 8441)."
  (declare (ignore backend))
  '(:http/1.1))

(defmethod backend-ws-compressions ((backend websocket-driver-backend))
  "RFC 7692 permessage-deflate via RSV1 wrap + chipz (not stock driver)."
  (declare (ignore backend))
  '(:deflate))

(defclass websocket-driver-connection (ws-connection)
  ((driver :initarg :driver :reader connection-driver)
   (role :initarg :role :accessor connection-role :initform :client)
   (deflate-p :initarg :deflate-p :accessor connection-deflate-p :initform nil)
   (pending-compressed-p :initform nil :accessor %pending-compressed-p)
   (pending-text-p :initform nil :accessor %pending-text-p)
   (message-handlers :initform nil :accessor %message-handlers)
   ;; permessage-deflate sends (deflate.lisp, #13): one writer at a time,
   ;; frames sent while :CONNECTING wait here for the handshake.
   (deflate-lock :initform (bt2:make-recursive-lock :name "ws deflate send")
     :reader %deflate-lock)
   (deflate-queue :initform nil :accessor %deflate-queue)))

(defun %alist-headers (headers)
  "Normalize to (string . string) for websocket-driver additional-headers."
  (loop for pair in headers
        for name = (string-downcase (string (if (consp pair) (car pair) pair)))
        for value = (if (consp pair) (cdr pair) nil)
        when value
          collect (cons name (if (stringp value) value (princ-to-string value)))))

(defmethod ready-state ((connection websocket-driver-connection))
  (let* ((driver (connection-driver connection))
         (rs (ignore-errors (websocket-driver:ready-state driver))))
    (cond
      ((null rs) (%connection-ready-state connection))
      ((keywordp rs) rs)
      ((integerp rs)
       (aref #(:connecting :open :closing :closed)
             (min (max rs 0) 3)))
      (t rs))))

(defmethod connect ((backend websocket-driver-backend) client url
                    &key transport
                      (connect-timeout (backend-connect-timeout backend))
                      (read-timeout (backend-read-timeout backend))
                      (write-timeout (backend-write-timeout backend)))
  "Connect over io-socket. CONNECT-TIMEOUT, READ-TIMEOUT and WRITE-TIMEOUT
(seconds or NIL) default to BACKEND's. A timeout is WS-DRIVER-TIMEOUT-ERROR
(a WS-TIMEOUT-ERROR), any other failure WS-DRIVER-CONNECTION-ERROR (a
WS-CONNECTION-ERROR), the original condition as WS-DRIVER-ERROR-CAUSE."
  (check-type connect-timeout (or null (real 0)))
  (check-type read-timeout (or null (real 0)))
  (check-type write-timeout (or null (real 0)))
  (let ((resolved (resolve-ws-transport backend client :transport transport))
        (compression (resolve-ws-compression backend client)))
    (unless (eq resolved :http/1.1)
      (error 'ws-transport-not-available
             :requested transport
             :negotiated resolved
             :message "websocket-driver only supports :http/1.1 Upgrade"))
    (let* ((headers (inject-auth-headers
                     (%alist-headers (ws-client-headers client))
                     :auth (ws-client-auth client)))
           (protocols (ws-client-protocols client)))
      (when (eq compression :deflate)
        (setf headers
              (acons "sec-websocket-extensions" (permessage-deflate-offer)
                     (remove "sec-websocket-extensions" headers
                             :key #'car :test #'string-equal))))
      (let* ((driver (apply #'websocket-driver:make-client
                            url
                            (append
                             (when protocols
                               (list :accept-protocols protocols))
                             (when headers
                               (list :additional-headers headers)))))
             (conn (make-instance 'websocket-driver-connection
                                  :driver driver
                                  :url url
                                  :ready-state :connecting
                                  :role :client)))
        (when (ws-client-proxy client)
          ;; websocket-driver has no proxy kw — document gap; fail loudly.
          (error 'unsupported-operation :operation :proxy
                                        :message "websocket-driver backend does not support :proxy yet"))
        (when (eq compression :deflate)
          (%install-deflate-parser conn)
          (%install-deflate-send conn))
        (flet ((fail (e)
                 (ignore-errors (websocket-driver:close-connection driver))
                 (error (%ws-error-for e "connect"))))
          (handler-case
              (multiple-value-bind (started resp)
                  (%with-captured-http-headers
                   (lambda ()
                     (let ((*connect-timeout* connect-timeout)
                           (*read-timeout* read-timeout)
                           (*write-timeout* write-timeout))
                       (apply #'websocket-driver:start-connection
                              driver
                              :verify (ws-client-verify client)
                              (when (ws-client-ca-path client)
                                (list :ca-path (ws-client-ca-path client)))))))
                (declare (ignore started))
                (when (eq compression :deflate)
                  (setf (connection-deflate-p conn)
                        (and (permessage-deflate-accepted-p
                              (%header-get resp "sec-websocket-extensions"))
                             t)))
                (setf (ws-protocol:%connection-ready-state conn) :open)
                conn)
            ;; SB-SYS:DEADLINE-TIMEOUT is no ERROR: a TLS wait whose deadline
            ;; io-socket did not translate (egao1980/io-protocol#10).
            (#+sbcl (or error sb-sys:deadline-timeout) #-sbcl error (e)
              (fail e))))))))

(defmethod send-text ((connection websocket-driver-connection) text &key)
  "On a closing or closed connection, or when the write fails and closes it,
WS-CONNECTION-CLOSED (ENSURE-CONNECTION-OPEN, #24). A write past the
backend's :WRITE-TIMEOUT drops the connection and is WS-DRIVER-TIMEOUT-ERROR."
  (when (ensure-connection-open connection 'send-text)
    (let ((*sending* (cons connection 'send-text)))
      (%with-io-errors ("send")
        (if (connection-deflate-p connection)
            (%send-deflated connection text :text)
            (websocket-driver:send-text (connection-driver connection) text))))))

(defmethod send-binary ((connection websocket-driver-connection) octets &key)
  "As SEND-TEXT."
  (when (ensure-connection-open connection 'send-binary)
    (let ((*sending* (cons connection 'send-binary)))
      (%with-io-errors ("send")
        (if (connection-deflate-p connection)
            (%send-deflated connection octets :binary)
            (websocket-driver:send-binary (connection-driver connection) octets))))))

(defmethod ping ((connection websocket-driver-connection) &optional payload &key)
  "As SEND-TEXT."
  (when (ensure-connection-open connection 'ping)
    (let ((*sending* (cons connection 'ping)))
      (%with-io-errors ("ping")
        (websocket-driver:send-ping (connection-driver connection) payload)))))

(defmethod close-connection ((connection websocket-driver-connection)
                             &key code reason)
  (let ((driver (connection-driver connection)))
    ;; Idempotent: a second close (with-connection unwind after an explicit
    ;; ws:close) is a no-op. The driver close stops its read thread
    ;; cooperatively (ssl-client-patch.lisp, #11); a stuck reader is reported
    ;; with the warning READ-THREAD-JOIN-TIMEOUT, which passes through here.
    (unless (eq (ws-protocol:%connection-ready-state connection) :closed)
      (ignore-errors
        (websocket-driver:close-connection
         driver
         (or reason "")
         (or code 1000)))
      (setf (ws-protocol:%connection-ready-state connection) :closed))
    t))

(defmethod on-event ((connection websocket-driver-connection) event handler)
  (if (eq event :message)
      (on :message (connection-driver connection)
          (lambda (msg)
            (funcall handler (%maybe-inflate-message connection msg))))
      (on event (connection-driver connection) handler)))
