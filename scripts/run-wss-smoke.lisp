;;;; Isolated WSS smoke child: the exit code is rove's result, and 1 when a
;;;; test thread outlives the suite. Expects cl-repo install + CL_SOURCE_REGISTRY.
(setf *debugger-hook*
      (lambda (c h)
        (declare (ignore h))
        (format *error-output* "~&WSS-SMOKE FAIL: ~A~%" c)
        (uiop:quit 1)))

(setf (uiop:getenv "WS_PROTOCOL_WSS") "1")
(setf (uiop:getenv "WS_PROTOCOL_WSS_CHILD") "1")

(asdf:load-system "cl-repository-client")
(cl-repository-client/asdf-integration:configure-asdf-source-registry)
(cl-repository-client/asdf-integration:load-system-init-files)

;; Require overlay when WSS smoke is the point of the job.
(asdf:load-system "cl+ssl")
(asdf:load-system "cl-stack-ssl")
(let ((sym (find-symbol "ENSURE-SSL" "CL-STACK-SSL")))
  (unless sym
    (error "cl-stack-ssl loaded but ENSURE-SSL missing"))
  (format t "~&; cl-stack-ssl => ~S~%" (multiple-value-list (funcall sym))))

(ql:quickload '("rove" "blackbird" "event-emitter" "websocket-driver"
                "clack" "clack-handler-hunchentoot" "hunchentoot")
              :silent t)
(asdf:load-system "ws-backend-websocket-driver/tests")

(let* ((before (bt2:all-threads))
       (ok (rove:run (asdf:find-system "ws-backend-websocket-driver/tests")))
       (left (ws-backend-websocket-driver/tests::threads-left-running before)))
  (format t "~&WSS-SMOKE ~A~%" (if ok "OK" "FAILED"))
  (when left
    (format t "~&WSS-SMOKE threads still running: ~{~A~^, ~}~%"
            (mapcar #'bt2:thread-name left)))
  (uiop:quit (if (and ok (null left)) 0 1)))
