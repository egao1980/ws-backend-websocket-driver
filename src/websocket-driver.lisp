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
or NIL (a send waits as long as the peer takes).")
   (max-frame-size :initarg :max-frame-size :initform +default-max-message-size+
                   :accessor backend-max-frame-size
                   :type (integer 1)
                   :documentation "Largest frame payload a client accepts from the
server, in octets. A frame header that declares more is refused before
anything is allocated: :ERROR with WS-DRIVER-MESSAGE-TOO-LARGE, close 1009.")
   (max-message-size :initarg :max-message-size :initform +default-max-message-size+
                     :accessor backend-max-message-size
                     :type (integer 1)
                     :documentation "Largest message, in octets, a connection accepts
from its peer (client and server): the assembled message, and a
permessage-deflate message after inflating. Over it: :ERROR with
WS-DRIVER-MESSAGE-TOO-LARGE, close 1009.")
   (close-timeout :initarg :close-timeout :initform 5
                  :accessor backend-close-timeout
                  :type (or null (real 0))
                  :documentation "Seconds a client's WS:CLOSE waits for the peer's
Close frame after sending its own, then the connection is dropped. NIL or 0:
no wait. A client's :CLOSE-TIMEOUT (ws-protocol 0.8.0) wins.")
   (ping-interval :initarg :ping-interval :initform 30
                  :accessor backend-ping-interval
                  :type (or null (real (0)))
                  :documentation "Seconds a server's connection may be silent before
its peer is sent a Ping; when as many pass again without an octet, the peer
is gone and the connection ends (#53). NIL: a vanished peer is not looked for."))
  (:default-initargs :name "websocket-driver"))

(defun make-websocket-driver-backend (&key (connect-timeout 30) read-timeout write-timeout
                                        (max-frame-size +default-max-message-size+)
                                        (max-message-size +default-max-message-size+)
                                        (close-timeout 5) (ping-interval 30))
  "A websocket-driver backend. CONNECT-TIMEOUT (default 30 s) bounds the TCP
connect and the opening handshake; READ-TIMEOUT and WRITE-TIMEOUT (default
NIL, no bound) are idle windows for the open connection. Seconds or NIL.
MAX-FRAME-SIZE and MAX-MESSAGE-SIZE (octets, default 16 MiB each) bound what
the peer may send; over them the connection closes with 1009. CLOSE-TIMEOUT
(default 5 s, NIL or 0 for none) is how long a client's close waits for the
peer's Close frame. PING-INTERVAL (default 30 s, NIL for never) is how long a
server's connection may be silent before its peer is sent a Ping; a peer that
says nothing for as long again is given up."
  (check-type connect-timeout (or null (real 0)))
  (check-type read-timeout (or null (real 0)))
  (check-type write-timeout (or null (real 0)))
  (check-type max-frame-size (integer 1))
  (check-type max-message-size (integer 1))
  (check-type close-timeout (or null (real 0)))
  (check-type ping-interval (or null (real (0))))
  (make-instance 'websocket-driver-backend
                 :connect-timeout connect-timeout
                 :read-timeout read-timeout
                 :write-timeout write-timeout
                 :max-frame-size max-frame-size
                 :max-message-size max-message-size
                 :close-timeout close-timeout
                 :ping-interval ping-interval))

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
   (max-message-size :initarg :max-message-size :initform +default-max-message-size+
                     :reader connection-max-message-size
                     :documentation "Inflated permessage-deflate messages stop past
this many octets (#31).")
   (close-timeout :initarg :close-timeout :initform nil :reader connection-close-timeout
                  :documentation "Seconds a close gives the peer for its Close frame. A
client's close waits for it; a server's returns, and the connection ends by then.")
   (closed-p :initform nil :accessor %closed-p
             :documentation "True once CLOSE-CONNECTION ran (it is idempotent).")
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
      ((null rs) (call-next-method))
      ((keywordp rs) rs)
      ((integerp rs)
       (aref #(:connecting :open :closing :closed)
             (min (max rs 0) 3)))
      (t rs))))

(defmethod connect ((backend websocket-driver-backend) client url
                    &key transport
                      (connect-timeout (backend-connect-timeout backend))
                      (read-timeout (backend-read-timeout backend))
                      (write-timeout (backend-write-timeout backend))
                      (max-frame-size (backend-max-frame-size backend))
                      (max-message-size (or (ws-protocol:ws-client-max-message-octets client)
                                            (backend-max-message-size backend)))
                      (close-timeout (or (ws-protocol:ws-client-close-timeout client)
                                         (backend-close-timeout backend))))
  "Connect over io-socket. CONNECT-TIMEOUT, READ-TIMEOUT and WRITE-TIMEOUT
(seconds or NIL), MAX-FRAME-SIZE and MAX-MESSAGE-SIZE (octets) default to
BACKEND's; CLIENT's :MAX-MESSAGE-OCTETS and :CLOSE-TIMEOUT (ws-protocol
0.8.0) win over BACKEND's message size and close timeout. A frame over
MAX-MESSAGE-SIZE is refused as one over MAX-FRAME-SIZE, before allocation.
A timeout is WS-DRIVER-TIMEOUT-ERROR (a WS-TIMEOUT-ERROR), any
other failure WS-DRIVER-CONNECTION-ERROR (a WS-CONNECTION-ERROR), the
original condition as WS-DRIVER-ERROR-CAUSE."
  (check-type connect-timeout (or null (real 0)))
  (check-type read-timeout (or null (real 0)))
  (check-type write-timeout (or null (real 0)))
  (check-type max-frame-size (integer 1))
  (check-type max-message-size (integer 1))
  (check-type close-timeout (or null (real 0)))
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
                            :max-length max-message-size
                            (append
                             (when protocols
                               (list :accept-protocols protocols))
                             (when headers
                               (list :additional-headers headers)))))
             (conn (make-instance 'websocket-driver-connection
                                  :driver driver
                                  :url url
                                  :ready-state :connecting
                                  :role :client
                                  :max-message-size max-message-size
                                  :close-timeout close-timeout)))
        ;; Our client class: its own START-CONNECTION, SEND and CLOSE-CONNECTION
        ;; (ssl-client-patch.lisp); websocket-driver's are left as they are.
        (change-class driver '%ws-client :target-url url
                                         :connection conn
                                         :max-frame-size (min max-frame-size max-message-size))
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
              (progn
                (let ((*connect-timeout* connect-timeout)
                      (*read-timeout* read-timeout)
                      (*write-timeout* write-timeout))
                  (apply #'websocket-driver:start-connection
                         driver
                         :verify (ws-client-verify client)
                         (when (ws-client-ca-path client)
                           (list :ca-path (ws-client-ca-path client)))))
                (when (eq compression :deflate)
                  ;; The response headers as this connection's handshake saw
                  ;; them (#34: no global hook on fast-http).
                  (setf (connection-deflate-p conn)
                        (and (permessage-deflate-accepted-p
                              (%header-get (%driver-handshake-headers driver)
                                           "sec-websocket-extensions"))
                             t)))
                (progn
                  ;; ws-protocol 0.9.0: the subprotocol the server answered with.
                  (setf (ws-protocol:connection-protocol conn)
                        (let ((name (%header-get (%driver-handshake-headers driver)
                                                 "sec-websocket-protocol")))
                          (and (stringp name) (plusp (length name)) name)))
                  (setf (ws-protocol:ready-state conn) :open))
                conn)
            ;; WITH-IO-DEADLINE turns a deadline on every Lisp into an
            ;; IO-SOCKET:IO-TIMEOUT (an ERROR), so ERROR catches it.
            (error (e) (fail e))))))))

(defun %check-send-state (connection operation)
  "Signal WS-CONNECTION-CLOSED when CONNECTION closed during the driver send.
WEBSOCKET-DRIVER's SEND :AROUND returns NIL when a peer close lands between
ENSURE-CONNECTION-OPEN and the write, dropping the frame silently (#26)."
  (when (member (ws-protocol:ready-state connection) '(:closing :closed))
    (error 'ws-connection-closed
           :connection connection
           :operation operation
           :message "the connection closed during the send")))

(defmethod send-text ((connection websocket-driver-connection) text &key)
  "On a closing or closed connection, or when the write fails and closes it,
WS-CONNECTION-CLOSED (ENSURE-CONNECTION-OPEN, #24). A write past the
backend's :WRITE-TIMEOUT drops the connection and is WS-DRIVER-TIMEOUT-ERROR."
  (when (ensure-connection-open connection 'send-text)
    (let ((*sending* (cons connection 'send-text)))
      (%with-io-errors ("send")
        (let ((value (if (connection-deflate-p connection)
                         (%send-deflated connection text :text)
                         (websocket-driver:send-text (connection-driver connection) text))))
          (%check-send-state connection 'send-text)
          value)))))

(defmethod send-binary ((connection websocket-driver-connection) octets &key)
  "As SEND-TEXT."
  (when (ensure-connection-open connection 'send-binary)
    (let ((*sending* (cons connection 'send-binary)))
      (%with-io-errors ("send")
        (let ((value (if (connection-deflate-p connection)
                         (%send-deflated connection octets :binary)
                         (websocket-driver:send-binary (connection-driver connection) octets))))
          (%check-send-state connection 'send-binary)
          value)))))

(defmethod ping ((connection websocket-driver-connection) &optional payload &key)
  "As SEND-TEXT."
  (when (ensure-connection-open connection 'ping)
    (let ((*sending* (cons connection 'ping)))
      (%with-io-errors ("ping")
        (let ((value (websocket-driver:send-ping (connection-driver connection) payload)))
          (%check-send-state connection 'ping)
          value)))))

(defmethod close-connection ((connection websocket-driver-connection)
                             &key code reason)
  (let ((driver (connection-driver connection)))
    ;; Idempotent: a second close (with-connection unwind after an explicit
    ;; ws:close) is a no-op. The driver close stops its read thread
    ;; cooperatively (ssl-client-patch.lisp, #11); a stuck reader is reported
    ;; with the warning READ-THREAD-JOIN-TIMEOUT, which passes through here.
    (unless (%closed-p connection)
      (let ((timeout (connection-close-timeout connection)))
        (flet ((send-close ()
                 (ignore-errors
                   (websocket-driver:close-connection driver (or reason "") (or code 1000)))))
          (if (eq (connection-role connection) :server)
              (%call-with-server-close-bound driver timeout #'send-close)
              (progn
                (when (typep driver '%ws-client)
                  (%close-handshake driver reason code timeout))
                (send-close)))))
      (setf (%closed-p connection) t
            (ws-protocol:ready-state connection) :closed))
    t))

(defmethod on-event ((connection websocket-driver-connection) event handler)
  (if (eq event :message)
      ;; One bridge per connection inflates each message once and hands it to
      ;; every handler; a message that fails to inflate fails the connection
      ;; instead (#32).
      (let ((first-p (null (%message-handlers connection))))
        (setf (%message-handlers connection)
              (append (%message-handlers connection) (list handler)))
        (when first-p
          (on :message (connection-driver connection)
              (lambda (msg)
                (let ((message (%inflate-or-fail connection msg)))
                  (when message
                    (dolist (h (%message-handlers connection))
                      (funcall h message))))))))
      (on event (connection-driver connection) handler)))
