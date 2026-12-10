(defsystem "ws-backend-websocket-driver"
  :version "0.8.0.1"
  :description "websocket-driver backend for ws-protocol (H1 Upgrade + H2 Extended CONNECT server + deflate)"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "ws-protocol" "0.6.0")
               "websocket-driver-client" "event-emitter" "usocket"
               (:version "io-socket" "0.3.0")
               ;; wss:// reader and writer threads share one TLS stream
               (:feature :sbcl "io-socket/tls")
               "bordeaux-threads" "trivial-garbage"
               "compression-protocol" "compression-backend-chipz" "babel")
  :properties
  (:cl-repo
   (:ci (:with ("ws-protocol" "cl-stack-ssl" "fast-websocket" "http2"
                "compression-protocol" "compression-backend-chipz")
         :load-before-test ("cl+ssl" "cl-stack-ssl" "http2/server/threaded"
                            "fast-websocket")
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

(defsystem "ws-backend-websocket-driver/tests"
  :depends-on ("ws-backend-websocket-driver" "rove"
               "websocket-driver" "clack" "clack-handler-hunchentoot"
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
               (:file "wss-test")
               (:file "mount-test")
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
