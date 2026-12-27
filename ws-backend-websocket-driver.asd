(defsystem "ws-backend-websocket-driver"
  :version "0.14.0"
  :description "websocket-driver backend for ws-protocol (H1 Upgrade + H2 Extended CONNECT server + deflate)"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on (;; first: it points cl+ssl, which websocket-driver-client loads, at its OpenSSL (#52)
               (:version "cl-stack-ssl" "3.5.9.30")
               (:version "ws-protocol" "0.10.0")
               "websocket-driver-client" "event-emitter" "usocket"
               "fast-http" "fast-websocket" "quri"
               (:version "io-socket" "0.12.0")
               ;; wss:// reader and writer threads share one TLS stream
               (:feature :sbcl "io-socket/tls")
               "bordeaux-threads" "trivial-garbage"
               ;; :max-output on decompress for every backend (#31)
               (:version "compression-protocol" "0.11.1")
               "compression-backend-chipz" "babel")
  :properties
  (:cl-repo
   (:ci (:with ("ws-protocol" "cl-stack-ssl" "fast-websocket" "http2"
                "compression-protocol" "compression-backend-chipz")
         :load-before-test ("cl-stack-ssl" "http2/server/threaded" "fast-websocket")
         :record-versions (("cl-stack-ssl" . "CL_STACK_SSL_VERSION")))))
  :serial t
  :pathname "src"
  :components ((:file "package")
               (:file "bounded-io")
               (:file "websocket-driver")
               (:file "ssl-client-patch")
               (:file "deflate")
               (:file "h2-server")
               (:file "server"))
  :in-order-to ((test-op (test-op "ws-backend-websocket-driver/tests"))))

;;; The H1 server (ws:make-server, ws:upgrade) loads websocket-driver-server and
;;; Clack with Hunchentoot when it is first used. A system that serves depends
;;; on this one, so that they are installed and loaded with it (#45).
(defsystem "ws-backend-websocket-driver/server"
  :description "ws-backend-websocket-driver with what its HTTP/1.1 server loads"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ("ws-backend-websocket-driver" "websocket-driver-server"
               "clack" "clack-handler-hunchentoot"))

(defsystem "ws-backend-websocket-driver/tests"
  :depends-on ("ws-backend-websocket-driver" "ws-backend-websocket-driver/server"
               (:version "rove" "0.15.1")
               (:version "rove-fixtures" "0.1.2")
               (:version "http-backend-async" "0.9.0")
               "event-backend-libuv"
               "http-backend-async/h2"
               "websocket-driver" "clack" "clack-handler-hunchentoot"
               ;; the server whose streams have a request timeout on every OS (#53)
               "http-server-protocol"
               (:version "http-server-backend-hunchentoot" "0.12.0")
               "hunchentoot" "bordeaux-threads" "babel"
               "usocket" "fast-websocket" "io-socket")
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "echo-fixture")
               (:file "backend-test")
               (:file "transport-test")
               (:file "close-test")
               (:file "timeout-test")
               (:file "limits-test")
               (:file "wss-test")
               (:file "mount-test")
               (:file "idle-test")
               (:file "server-close-test")
               (:file "handshake-answer-test")
               (:file "h2-server-test"))
  :perform (test-op (o c)
                    (let* ((before (symbol-call :bt2 :all-threads))
                           (passed (symbol-call :rove :run c))
                           (left (symbol-call :ws-backend-websocket-driver/tests
                                              :threads-left-running before)))
                      (unless passed
                        (error "tests failed for ~A" (component-name c)))
                      (when left
                        (error "threads still running after the tests of ~A: ~{~A~^, ~}"
                               (component-name c)
                               (mapcar (lambda (thread) (symbol-call :bt2 :thread-name thread))
                                       left))))))
