(defpackage #:ws-backend-websocket-driver/tests
  (:use #:cl #:rove #:ws-protocol #:ws #:ws-backend-websocket-driver)
  (:shadowing-import-from #:ws #:close #:connect #:connect-async #:ping #:send #:accept))

(in-package #:ws-backend-websocket-driver/tests)

(defun threads-left-running (before)
  "Threads not in BEFORE that are still alive. The test-op fails on any: each
test stops the servers and threads it starts before it returns. A thread that
outlives the suite is unwound by the exit of the image mid-work, which printed
\"compilation unit aborted; caught 1 fatal ERROR condition\" (#17). No grace
period: the leaked H2 connection thread of #17 ended within half a second, so
a wait would hide it.

The WSS child run (WS_PROTOCOL_WSS_CHILD) keeps its SSL echo server open on
purpose (see wss-test.lisp), so it is not checked."
  (unless (%wss-child-p)
    (remove-if (lambda (thread)
                 (or (member thread before)
                     (not (bt2:thread-alive-p thread))))
               (bt2:all-threads))))
