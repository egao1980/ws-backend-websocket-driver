(defpackage #:ws-backend-websocket-driver
  (:use #:cl #:ws-protocol)
  (:import-from #:event-emitter #:on)
  (:export #:websocket-driver-backend
           #:make-websocket-driver-backend
           #:websocket-driver-connection
           #:connection-deflate-p
           #:deflate-message
           #:inflate-message
           #:h2-ws-server-available-p
           #:h2-ws-connection
           #:*read-thread-join-timeout*
           #:read-thread-join-timeout
           #:read-thread-join-timeout-thread
           #:read-thread-join-timeout-seconds
           ;; timeouts (io-socket)
           #:backend-connect-timeout
           #:backend-read-timeout
           #:backend-write-timeout
           #:ws-driver-timeout-error
           #:ws-driver-connection-error
           ;; deprecated 0.7.0, removed in 0.8.0: ws-protocol:ws-error-cause
           #:ws-driver-error-cause))

(in-package #:ws-backend-websocket-driver)
