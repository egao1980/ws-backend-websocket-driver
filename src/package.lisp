(defpackage #:ws-backend-websocket-driver
  (:use #:cl #:ws-protocol)
  (:import-from #:event-emitter #:on)
  (:export #:websocket-driver-backend
           #:make-websocket-driver-backend
           #:websocket-driver-connection
           #:connection-deflate-p
           #:connection-max-message-size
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
           ;; frame and message limits (#30, #31)
           #:+default-max-message-size+
           #:backend-max-frame-size
           #:backend-max-message-size
           #:ws-driver-message-too-large
           #:ws-driver-message-too-large-size
           #:ws-driver-message-too-large-limit
           #:backend-ping-interval
           #:ws-driver-handshake-error))

(in-package #:ws-backend-websocket-driver)
