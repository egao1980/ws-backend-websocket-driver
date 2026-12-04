;;;; Run the WSS smoke in the test image on every CI OS (#19): its SSL echo
;;;; server is stopped like the cleartext one, and the test-op fails on a
;;;; thread that outlives the suite. An explicit WS_PROTOCOL_WSS wins.

(unless (uiop:getenv "WS_PROTOCOL_WSS")
  (format t "~&; ci: pre-test WS_PROTOCOL_WSS=1 WS_PROTOCOL_WSS_CHILD=1~%")
  (setf (uiop:getenv "WS_PROTOCOL_WSS") "1"
        (uiop:getenv "WS_PROTOCOL_WSS_CHILD") "1"))
