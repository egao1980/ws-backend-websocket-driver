(in-package #:ws-backend-websocket-driver/tests)

;;; ws-protocol#40: a refused handshake keeps the server's status and text.

(defun %refusal-of (head body &key stall)
  "What WS:CONNECT signals when the server answers with the lines of HEAD and the text
BODY, and closes, or with STALL keeps the connection open and silent. Second value: the
seconds it took."
  (%call-with-raw-server
   (lambda (stream)
     (%read-request-head stream)
     (write-sequence (babel:string-to-octets
                      (format nil "~{~A~C~C~}~C~C~A"
                              (loop for line in head
                                    append (list line #\Return #\Newline))
                              #\Return #\Newline body)
                      :encoding :utf-8)
                     stream)
     (force-output stream)
     (if stall
         (%drain stream)
         (close stream)))
   (lambda (port)
     (%timed (lambda ()
               (ws:connect (format nil "ws://127.0.0.1:~D/ws" port)
                           :backend (make-websocket-driver-backend :connect-timeout 10)))))))

(defun %crlf (&rest lines)
  (format nil "~{~A~}" (loop for line in lines append (list line #\Return #\Newline))))

(deftest-parametrize a-refusal-keeps-status-and-text
    ((head body status answer)
     :ids ("length" "until-the-end" "chunked" "no-body" "utf-8")
     ('("HTTP/1.1 403 Forbidden" "Content-Length: 13") "not from here" 403 "not from here")
     ('("HTTP/1.1 503 Busy" "Connection: close") "try later" 503 "try later")
     ('("HTTP/1.1 400 Bad Request" "Transfer-Encoding: chunked")
      (%crlf "4" "wiki" "5" "pedia" "0" "") 400 "wikipedia")
     ('("HTTP/1.1 404 Not Found" "Content-Length: 0") "" 404 nil)
     ('("HTTP/1.1 403 Forbidden" "Connection: close")
      (string (code-char 233)) 403 (string (code-char 233))))
  (let ((refusal (%refusal-of head body)))
    (ok (typep refusal 'ws-protocol:ws-handshake-error))
    (ok (typep refusal 'ws-driver-connection-error) "it stays a connection error")
    (ok (eql (ws-protocol:ws-handshake-error-status refusal) status))
    (ok (equal (ws-protocol:ws-handshake-error-answer refusal) answer))))

(deftest a-long-answer-is-cut
  (let ((refusal (%refusal-of '("HTTP/1.1 403 Forbidden" "Connection: close")
                              (make-string 100000 :initial-element #\x))))
    (ok (eql (ws-protocol:ws-handshake-error-status refusal) 403))
    (ok (<= 1 (length (ws-protocol:ws-handshake-error-answer refusal)) 4096))))

(deftest an-answer-that-stalls-does-not-hold-the-status-back
  (multiple-value-bind (refusal seconds)
      (%refusal-of '("HTTP/1.1 403 Forbidden" "Content-Length: 100") "half" :stall t)
    (ok (eql (ws-protocol:ws-handshake-error-status refusal) 403))
    (ok (equal (ws-protocol:ws-handshake-error-answer refusal) "half"))
    (ok (< seconds 5))))
