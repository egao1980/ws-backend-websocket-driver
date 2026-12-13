(in-package #:ws-backend-websocket-driver)

;;; RFC 7692 permessage-deflate around websocket-driver frames.
;;;
;;; websocket-driver / fast-websocket reject RSV1 and have no extension
;;; hook. We offer/accept Sec-WebSocket-Extensions, strip RSV1 before the
;;; stock parser (rewrite text→binary so UTF-8 is not applied to deflate
;;; bytes), inflate in the :message bridge, and compose RSV1 frames on send.

(defparameter +deflate-sync-tail+
  (coerce #(0 0 255 255) '(simple-array (unsigned-byte 8) (*))))

(defun %as-octets (data)
  (cond
    ((stringp data)
     (babel:string-to-octets data :encoding :utf-8))
    ((and (vectorp data) (not (stringp data)))
     (coerce data '(simple-array (unsigned-byte 8) (*))))
    (t (error 'ws-protocol-error
              :message (format nil "deflate payload not octets/string: ~S"
                               (type-of data))))))

(defun deflate-message (data)
  "RFC 7692 compress: raw DEFLATE, drop trailing 00 00 FF FF."
  (let ((raw (compression-protocol:compress (%as-octets data)
                                            :algorithm :deflate)))
    (if (and (>= (length raw) 4)
             (equalp (subseq raw (- (length raw) 4)) +deflate-sync-tail+))
        (subseq raw 0 (- (length raw) 4))
        raw)))

(defparameter +deflate-final-block+
  ;; chipz requires BFINAL. SYNC_FLUSH (00 00 FF FF) alone is not enough;
  ;; 03 00 is an empty static final block (zlib -MAX_WBITS workaround).
  (coerce #(3 0) '(simple-array (unsigned-byte 8) (*))))

(defun inflate-message (data)
  "RFC 7692 decompress: append 00 00 FF FF plus a final empty block."
  (let* ((octets (%as-octets data))
         (n (length octets))
         (padded (make-array (+ n 6) :element-type '(unsigned-byte 8))))
    (replace padded octets)
    (replace padded +deflate-sync-tail+ :start1 n)
    (replace padded +deflate-final-block+ :start1 (+ n 4))
    (compression-protocol:decompress padded :algorithm :deflate)))

(defun %ws-base-sym (name)
  (or (find-symbol name :websocket-driver.ws.base)
      (error "websocket-driver.ws.base missing ~A" name)))

(defun %parser-slot ()
  (or (find-symbol "PARSER" :websocket-driver.ws.base)
      (error "websocket-driver.ws.base::PARSER missing")))

(defun %driver-parser (driver)
  (slot-value driver (%parser-slot)))

(defun %set-driver-parser (driver value)
  (setf (slot-value driver (%parser-slot)) value))

(defun %driver-socket (driver)
  (funcall (symbol-function (%ws-base-sym "SOCKET")) driver))

(defun %header-get (headers name)
  (when (hash-table-p headers)
    (or (gethash name headers)
        (gethash (string-downcase name) headers)
        (loop for k being the hash-keys of headers using (hash-value v)
              when (string-equal (string k) name)
                return v))))

(defun %with-captured-http-headers (thunk)
  "Run THUNK while wrapping fast-http:MAKE-PARSER so the handshake
   header-callback is visible. Returns (values thunk-result headers)."
  (let ((captured nil)
        (make (find-symbol "MAKE-PARSER" :fast-http)))
    (if (and make (fboundp make))
        (let ((orig (symbol-function make)))
          (unwind-protect
               (progn
                 (setf (symbol-function make)
                       (lambda (http &rest keys &key header-callback
                                &allow-other-keys)
                         (apply orig http
                                :header-callback
                                (lambda (headers)
                                  (setf captured headers)
                                  (when header-callback
                                    (funcall header-callback headers)))
                                (loop for (k v) on keys by #'cddr
                                      unless (eq k :header-callback)
                                        collect k and collect v))))
                 (values (funcall thunk) captured))
            (setf (symbol-function make) orig)))
        (values (funcall thunk) nil))))

(defun %install-deflate-parser (conn)
  "Strip RSV1 (and rewrite text→binary) so fast-websocket accepts the frame."
  (let* ((driver (connection-driver conn))
         (orig (%driver-parser driver)))
    (unless (functionp orig)
      (error 'ws-connection-error
             :message "websocket-driver parser missing before deflate wrap"))
    (%set-driver-parser
     driver
     (lambda (data &key start end)
       (let ((start (or start 0))
             (end (or end (length data))))
         (when (and (vectorp data) (< start end))
           (let ((b (aref data start)))
             (when (logtest #x40 b)
               (let ((opcode (logand b #x0F)))
                 (setf (%pending-compressed-p conn) t
                       (%pending-text-p conn) (= opcode 1))
                 (setf (aref data start)
                       (logior (logand b #x80)
                               (logand b #x30)
                               (if (= opcode 1) 2 opcode)))))))
         (funcall orig data :start start :end end))))))

(defun %maybe-inflate-message (conn msg)
  (cond
    ((not (%pending-compressed-p conn))
     msg)
    (t
     (let ((text-p (%pending-text-p conn)))
       (setf (%pending-compressed-p conn) nil
             (%pending-text-p conn) nil)
       (handler-case
           (let* ((octets (if (stringp msg)
                              (babel:string-to-octets msg :encoding :iso-8859-1)
                              msg))
                  (raw (inflate-message octets)))
             (if text-p
                 (babel:octets-to-string raw :encoding :utf-8)
                 raw))
         (error (c)
           (error 'ws-protocol-error
                  :message (format nil "permessage-deflate inflate failed: ~A" c))))))))

(defun %server-write-failed (conn condition)
  "A server write to CONN failed with CONDITION. As websocket-driver's server
SEND: mark the driver closed and emit :close 1006. Inside a caller's send
(*SENDING*) then WS-CONNECTION-CLOSED with CONDITION as cause (#13)."
  (let ((driver (connection-driver conn)))
    (unless (eq (websocket-driver:ready-state driver) :closed)
      (setf (websocket-driver:ready-state driver) :closed)
      (websocket-driver:emit :close driver
                             :code 1006 :reason "websocket connection closed"))
    (when *sending*
      (error 'ws-connection-closed :connection (car *sending*)
                                   :operation (cdr *sending*)
                                   :message "the write failed"
                                   :cause condition))))

(defun %write-raw-frame (conn frame)
  (let ((socket (%driver-socket (connection-driver conn))))
    (if (eq (connection-role conn) :server)
        (let ((write (find-symbol "WRITE-SEQUENCE-TO-SOCKET" :clack.socket)))
          (unless write
            (error 'ws-connection-error
                   :message "clack.socket:WRITE-SEQUENCE-TO-SOCKET missing"))
          (handler-case (funcall write socket frame)
            (error (e) (%server-write-failed conn e))))
        ;; Client: the same bounded write as websocket-driver's SEND.
        (%send-frame (connection-driver conn) frame))))

(defun %deflate-frame (conn data type)
  "DATA compressed into one RSV1 frame of TYPE (octets), masked on a client."
  (let* ((compressed (deflate-message data))
         (masking (eq (connection-role conn) :client))
         (compose (or (find-symbol "COMPOSE-FRAME" :fast-websocket)
                      (error "fast-websocket:COMPOSE-FRAME missing")))
         (frame (funcall compose compressed :type type :masking masking)))
    (setf (aref frame 0) (logior (aref frame 0) #x40))
    frame))

(defun %flush-deflate-queue (conn)
  "Write the frames queued while :CONNECTING, oldest first, while CONN is
open; drop the rest. The caller holds the deflate lock."
  (loop for frame in (shiftf (%deflate-queue conn) nil)
        while (eq (ready-state conn) :open)
        do (%write-raw-frame conn frame)))

(defun %install-deflate-send (conn)
  "Flush CONN's queued deflate frames once its handshake is done."
  (on :open (connection-driver conn)
      (lambda (&rest args)
        (declare (ignore args))
        (bt2:with-recursive-lock-held ((%deflate-lock conn))
          (%flush-deflate-queue conn)))))

(defun %send-deflated (conn data type)
  "Send DATA as one permessage-deflate frame of TYPE, with the ready-state
rules of websocket-driver's SEND (#13): while :CONNECTING it is queued and
written once the handshake is done; on a closing or closed connection it is
WS-CONNECTION-CLOSED (ENSURE-CONNECTION-OPEN, CONTINUE drops it). One frame
is written at a time."
  (let ((frame (%deflate-frame conn data type)))
    (bt2:with-recursive-lock-held ((%deflate-lock conn))
      (cond
        ((eq (ready-state conn) :connecting)
         (setf (%deflate-queue conn) (nconc (%deflate-queue conn) (list frame)))
         t)
        (t
         (%flush-deflate-queue conn)
         ;; Checked again: a close may have run since SEND-TEXT's check.
         (when (ensure-connection-open conn (if *sending* (cdr *sending*) 'send-text))
           (%write-raw-frame conn frame)
           t))))))
