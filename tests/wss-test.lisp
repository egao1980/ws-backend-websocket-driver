(in-package #:ws-backend-websocket-driver/tests)

;;; WSS smoke (#35). Gated by WS_PROTOCOL_WSS=1. The SSL echo server is
;;; stopped like the cleartext one (#19).

(defun %wss-enabled-p ()
  (let ((v (uiop:getenv "WS_PROTOCOL_WSS")))
    (and v (not (member v '("0" "false" "no" "") :test #'string-equal)))))

(defun %wss-child-p ()
  (let ((v (uiop:getenv "WS_PROTOCOL_WSS_CHILD")))
    (and v (not (member v '("0" "false" "no" "") :test #'string-equal)))))

(defun %run-wss-in-child ()
  "Spawn scripts/run-wss-smoke.lisp via ros; inherit CL_SOURCE_REGISTRY."
  (let* ((script (namestring
                  (truename
                   (asdf:system-relative-pathname
                    "ws-backend-websocket-driver" "scripts/run-wss-smoke.lisp"))))
         (root (namestring
                (truename (asdf:system-relative-pathname
                           "ws-backend-websocket-driver" ""))))
         (reg (or (uiop:getenv "CL_SOURCE_REGISTRY")
                  (format nil "~A//:" root)))
         (cmd (format nil "cd ~A && WS_PROTOCOL_WSS=1 WS_PROTOCOL_WSS_CHILD=1 CL_SOURCE_REGISTRY=~A ros -l ~A"
                      (uiop:escape-sh-token root)
                      (uiop:escape-sh-token reg)
                      (uiop:escape-sh-token script)))
         (code (nth-value
                2
                (uiop:run-program
                 cmd
                 :output *standard-output*
                 :error-output *error-output*
                 :ignore-error-status t
                 :shell t))))
    (zerop code)))

(defun %wss-echo-burst (n)
  "Send N messages over one wss:// connection of the current *WS-BACKEND*
   while the read thread receives their echoes (reader and writer on one TLS
   stream at once). True iff all N come back in order, with no :error."
  (let* ((lock (bt2:make-lock))
         (got '())
         (errors '())
         (conn (ws:connect (echo-url :path "/echo" :host "127.0.0.1") :verify nil))
         (want (loop for i below n collect (format nil "burst-~D-~A" i
                                                   (make-string (* 97 (mod i 50))
                                                                :initial-element #\b)))))
    (ws:on conn :message (lambda (msg) (bt2:with-lock-held (lock) (push msg got))))
    (ws:on conn :error (lambda (e) (bt2:with-lock-held (lock) (push e errors))))
    (dolist (m want) (ws:send conn m))
    (let ((all (%wait (lambda () (bt2:with-lock-held (lock) (= n (length got))))
                      :timeout 20.0)))
      (ws:close conn)
      (and (ok all (format nil "WSS burst: ~D of ~D echoes" (length got) n))
           (ok (equal want (reverse got)) "WSS burst: echoes in order")
           (ok (null errors) (format nil "WSS burst: no :error (~S)" errors))))))

(defun %wss-close-wakes-reader ()
  "wss:// without a read timeout: the read thread blocks in its TLS read and
   ws:close wakes it at once (io-socket:deadline-stream-shutdown)."
  (let ((*ws-backend* (make-websocket-driver-backend))
        (pass t))
    (dotimes (i 5 pass)
      (let ((conn (ws:connect (echo-url :path "/echo" :host "127.0.0.1") :verify nil)))
        (sleep 0.3)
        (multiple-value-bind (seconds join-timeouts exited) (%close-timing conn)
          (setf pass (and pass
                          (ok (< seconds 0.25)
                              (format nil "WSS close ~D returned in ~,3F s" i seconds))
                          (ok (zerop join-timeouts) "WSS close: no join timeout")
                          (ok exited "WSS close: the reader has exited"))))))))

(defun %wss-contexts-freed (n)
  "Connect to the SSL echo server and close, N times. True iff every
CL+SSL:MAKE-CONTEXT is matched by a CL+SSL:SSL-CTX-FREE (#33)."
  #-sbcl (declare (ignore n))
  #-sbcl t
  #+sbcl
  (let ((news 0)
        (frees 0)
        (lock (bt2:make-lock)))
    (sb-int:encapsulate 'cl+ssl:make-context 'ws-count
                        (lambda (f &rest args)
                          (bt2:with-lock-held (lock) (incf news))
                          (apply f args)))
    (sb-int:encapsulate 'cl+ssl:ssl-ctx-free 'ws-count
                        (lambda (f &rest args)
                          (bt2:with-lock-held (lock) (incf frees))
                          (apply f args)))
    (unwind-protect
         (let ((*ws-backend* (make-websocket-driver-backend)))
           (dotimes (i n)
             (ws:close (ws:connect (echo-url :path "/echo" :host "127.0.0.1")
                                   :verify nil)))
           (ok (and (= news n) (= frees n))
               (format nil "WSS: ~D connects made ~D SSL contexts, freed ~D"
                       n news frees)))
      (sb-int:unencapsulate 'cl+ssl:make-context 'ws-count)
      (sb-int:unencapsulate 'cl+ssl:ssl-ctx-free 'ws-count))))

(defun %wss-assertions ()
  "Run WSS echo checks against an SSL echo server, then stop it.
   Returns T iff every assertion passed."
  (let ((ca (test-cert-path "server.crt"))
        (*ws-backend* (make-websocket-driver-backend))
        (pass t))
    (setf pass (and pass (ok (probe-file ca))))
    (with-echo-server (:ssl t)
      ;; Bind is 127.0.0.1; use that host (not localhost → ::1) so SAN IP matches.
      (let ((got nil)
            (url (echo-url :path "/echo" :host "127.0.0.1")))
        (let ((conn (ws:connect url
                                :verify t
                                :ca-path (namestring (truename ca)))))
          (ws:on conn :message (lambda (msg) (setf got msg)))
          (ws:send conn "wss-ping")
          (setf pass (and pass (ok (%wait (lambda () (equal got "wss-ping"))
                                          :timeout 5.0))))
          (setf pass (and pass (ok (equal "wss-ping" got))))
          (ws:close conn))
        (setf got nil)
        (let ((conn (ws:connect url :verify nil)))
          (ws:on conn :message (lambda (msg) (setf got msg)))
          (ws:send conn "insecure-ok")
          (setf pass (and pass (ok (%wait (lambda () (equal got "insecure-ok"))
                                          :timeout 5.0))))
          (setf pass (and pass (ok (equal "insecure-ok" got))))
          (ws:close conn))
        ;; #11 over TLS: close mid-stream (shutdown(2) under cl+ssl), then fork.
        (let ((counts (%busy-close-loop 100 (echo-url :path "/flood" :host "127.0.0.1")
                                        :verify nil)))
          (setf pass (and pass (%wss-contexts-freed 20)))
          (setf pass (and pass (ok (%all-zero-p counts)
                                   (format nil "WSS busy close: failure counts ~S" counts))))
          ;; io-protocol#12: with BOTH timeouts set the socket stays non-blocking and
          ;; the read thread and senders share one TLS stream (io-socket/tls on
          ;; SBCL). This stalled before io-socket 0.3.0.
          (let* ((*ws-backend* (make-websocket-driver-backend :read-timeout 10
                                                              :write-timeout 10))
                 (counts (%busy-close-loop 100 (echo-url :path "/flood" :host "127.0.0.1")
                                           :verify nil)))
            (setf pass (and pass (ok (%all-zero-p counts)
                                     (format nil "WSS busy close with read/write timeouts: ~
                                          failure counts ~S" counts))))
            (setf pass (and pass (%wss-echo-burst 200))))
          ;; No read timeout: close wakes the TLS reader blocked in its read.
          (setf pass (and pass (%wss-close-wakes-reader))))))
    (format t "~&WSS-SMOKE assertions ~A~%" (if pass "ok" "FAILED"))
    pass))

(deftest wss-echo-smoke
  "Local wss:// echo with self-signed cert (#35)."
  (if (not (%wss-enabled-p))
      (skip "set WS_PROTOCOL_WSS=1 to run WSS smoke")
      (if (%wss-child-p)
          (ok (%wss-assertions) "WSS assertions passed")
          (ok (%run-wss-in-child) "WSS child smoke exited 0"))))
