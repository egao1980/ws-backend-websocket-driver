# ws-backend-websocket-driver

[`websocket-driver`](https://github.com/fukamachi/websocket-driver) backend for [`ws-protocol`](https://github.com/egao1980/ws-protocol). RFC 6455 `:http/1.1` Upgrade **client + server**, plus RFC 8441 Extended CONNECT **server** (`:transport :http/2`, TLS). RFC 7692 **permessage-deflate** (`:compression :deflate`) is a thin extension handshake + RSV1 wrap; inflate/deflate uses `compression-protocol` / chipz (the stock driver has no extension hook).

Server: `ws:make-server` / `ws:accept` via Clack/Hunchentoot (H1) or zellerin `http2/server` (H2, advertises `SETTINGS_ENABLE_CONNECT_PROTOCOL`). H2 client remains [`http-backend-async`](https://github.com/egao1980/http-backend-async). Windows H1 is [`http-backend-winhttp`](https://github.com/egao1980/http-backend-winhttp). `http2/server/threaded` may not load on Windows.

**Your own Clack app (0.8.0, ws-protocol 0.6.0).** `ws:upgrade` mounts a websocket next to your HTTP routes on one Clack/Hunchentoot app; this backend's `accept-response` returns the H1 responder that starts the driver and sets the ready state `:open`:

```lisp
(setf ws:*ws-backend* (ws-backend-websocket-driver:make-websocket-driver-backend))
(defun app (env)
  (if (string= (getf env :path-info) "/ws")
      (ws:upgrade env :on-connect (lambda (conn)
                                    (ws:on conn :message
                                           (lambda (msg) (ws:send conn msg)))))
      '(200 (:content-type "text/plain") ("hello"))))
(clack:clackup #'app :server :hunchentoot :port 5000)
```

H2 Extended CONNECT is served by `make-ws-server :transport :http/2` only; `accept-response` covers H1 Upgrade.

Peer canary: `parity/python/echo_client.py` (`websockets`, H1).

```lisp
(asdf:load-system "ws-backend-websocket-driver")
(let ((backend (ws-backend-websocket-driver:make-websocket-driver-backend)))
  (ws:with-connection (conn "ws://127.0.0.1:5000/echo"
                            :backend backend :transport :http/1.1)
    (ws:on conn :message (lambda (msg) (print msg)))
    (ws:send conn "hi")))
```

Local echo demo: `ros -l scripts/demo.lisp`. Recipes: [cl-stack websocket cookbook](https://github.com/egao1980/cl-stack/blob/main/docs/cookbooks/websocket.md).

`wss://` uses cl+ssl (driver); production TLS = `cl-stack-ssl` overlay.

## Serving (0.12.0)

- **Depend on `ws-backend-websocket-driver/server` to serve.** The HTTP/1.1 server (`ws:make-server`, `ws:upgrade`) loads `websocket-driver-server`, `clack` and `clack-handler-hunchentoot` when it is first used. That system names them, so they are installed and loaded with yours. With the plain system alone, a fresh install signals `Component "websocket-driver-server" not found` at the first accept (#45).
- **Subprotocols (ws-protocol 0.9.0).** `ws:upgrade`, `ws:accept` and `ws:make-server` take `:protocols`. The server answers with the first of its list that the client offered; `connection-protocol` gives it on both ends. A client that offered subprotocols refuses an answer that names none (`ws-connection-error`, "Sec-WebSocket-Protocol mismatch"), as a browser does. The `:http/2` server names none yet.

## Timeouts

The client's TCP connection is an [io-socket](https://github.com/egao1980/io-protocol#io-socket-deadline-bounded-socket-streams) `deadline-stream` (a non-blocking socket whose every wait is bounded) on every OS, Windows included. The timeouts are options of the backend, and the backend's `connect` method also takes them per call (the `ws:connect` facade passes none, so the backend's values apply):

```lisp
(ws-backend-websocket-driver:make-websocket-driver-backend
 :connect-timeout 10 :read-timeout 60 :write-timeout 10)

(ws-protocol:connect backend client "wss://example.org/ws" :connect-timeout 5)
```

| Option | Default | |
|--------|---------|--|
| `:connect-timeout` | `30` | Seconds for the TCP connect, then again for the opening handshake (TLS and the HTTP Upgrade, as one `io-socket:with-io-deadline`). A server that accepts and stays silent, or never answers the Upgrade, fails here. |
| `:read-timeout` | `nil` | Idle read window once open. Over `ws://` it is the stream's idle window: every octet received restarts it. Over `wss://` (SBCL) it is the same idle window, on the TLS stream; on other Lisps each frame read runs under `with-io-deadline` of this length. When it passes, the connection emits `:error` with a `ws-driver-timeout-error` and closes. `nil`: wait for frames forever. |
| `:write-timeout` | `nil` | Idle write window once open (every octet sent restarts it, over `ws://` and, on SBCL, `wss://`; `wss://` on other Lisps: each 64 KiB of a frame and the flush run under `with-io-deadline`). A send to a peer that stops reading drops the connection and signals `ws-driver-timeout-error`. `nil`: a send waits as long as the peer takes. |

Seconds may be any non-negative real or `nil`. With nothing passed, only the connect and the opening handshake gain a bound (30 s); everything else behaves as before.

**Conditions.** A timeout is `ws-driver-timeout-error` (a `ws-protocol:ws-timeout-error`); a connect that fails (refused, reset, TLS or handshake error) is `ws-driver-connection-error` (a `ws-protocol:ws-connection-error`). `ws-protocol:ws-error-cause` (ws-protocol 0.5.0) returns the original condition (the 0.7.0 alias `ws-driver-error-cause` was removed in 0.8.0): an `io-socket:io-timeout` subclass (`io-connect-timeout`, `io-read-timeout`, `io-write-timeout`, or `io-timeout` with operation `:wait` for a TLS wait), `io-socket:io-socket-error`, or the cl+ssl / handshake error. `connect` signals them; `ws:send` / `ws:ping` signal the write timeout; the read timeout arrives as the `:error` event, since frames are read on the driver's own thread.

**Closed connection (0.9.0, ws-protocol 0.7.0).** `ws:send` / `ws:ping` after `ws:close`, or after the peer closed, signal `ws-protocol:ws-connection-closed` (a `ws-connection-error`); nothing is sent. Restart `continue` drops the message. A write that fails and closes the connection mid-send signals it too, with the socket error as `ws-error-cause`. A send racing a peer close also signals when websocket-driver's `send :around` would otherwise drop the frame silently (0.11.2, [#26](https://github.com/egao1980/ws-backend-websocket-driver/issues/26)).

**permessage-deflate sends (0.9.1).** Compressed sends follow the same rules: a send racing `ws:close` (either side) signals `ws-connection-closed`, never a raw socket error; a server send from `on-connect` (still `:connecting`) is queued and written after the handshake, as websocket-driver does for uncompressed frames.

**Limits** (io-socket's): TLS waits are bounded on SBCL only; on ECL and other Lisps without io-socket write support, writes are not bounded. Over `wss://` on SBCL the cl+ssl stream is wrapped with `io-socket:wrap-tls` (system `io-socket/tls`, io-socket ≥ 0.3.0): the read thread and senders share one TLS stream on a non-blocking socket, with or without `:read-timeout` / `:write-timeout` ([io-protocol#12](https://github.com/egao1980/io-protocol/issues/12), fixed). `io-socket/tls` is SBCL only (and not tested on Windows by io-socket); on other Lisps `wss://` uses cl+ssl's own stream as before, and its read and write bounds are per frame (and per 64 KiB) under `with-io-deadline`. The read thread blocks in its read with no polling; `close` wakes it with `io-socket:deadline-stream-shutdown` on every OS, Windows included. The server side (Clack/Hunchentoot, `http2/server`) owns its sockets; its read timeout is replaced as the next section says.

## Idle connections and vanished clients (0.13.0)

A connection of the HTTP/1.1 server may be silent for as long as the client likes. The request read timeout of the HTTP server (20 s in Hunchentoot) no longer applies once the connection is upgraded ([#53](https://github.com/egao1980/ws-backend-websocket-driver/issues/53)). **0.11.0 to 0.12.0 closed an idle connection (1006) after that timeout** wherever the server has a read timeout that works: update.

A client that vanished without closing is found with a Ping:

| Option | Default | |
|---|---|---|
| `:ping-interval` | `30` | Server: seconds without an octet from the client before it is sent a Ping. When as many pass again without one, the connection emits `:error` with a `ws-driver-timeout-error` and closes, so a dead client goes within two intervals. Any octet counts as life, not only the Pong. `nil`: never ask, never give up. |

Browsers and WebSocket libraries answer a Ping on their own; the application sees nothing. On another HTTP server than the stack's (stock Clack), whose streams keep their own read timeout, the interval is checked each time that timeout passes. A frame that stalls half way for that long ends the connection too. The `:http/2` server sends no Ping yet.

## Frame and message limits (0.10.0)

What a peer may send is bounded. Options of the backend, and of its `connect` per call:

| Option | Default | |
|---|---|---|
| `:max-frame-size` | 16 MiB | Client and server (0.11.0): largest frame payload accepted from the peer. A header that declares more (or more than `:max-message-size`) is refused before anything is allocated; payloads are read in chunks as they arrive. |
| `:max-message-size` | 16 MiB | Client and server: largest assembled message, and largest permessage-deflate message after inflating (`compression-protocol` `:max-output`, so a deflate bomb never allocates past it). A client's `:max-message-octets` (ws-protocol 0.8.0) wins. |

Over a limit the connection emits `:error` with `ws-driver-message-too-large` (a `ws-protocol:ws-protocol-error`; `ws-driver-message-too-large-size` / `-limit`, and for inflating `ws-error-cause` is `compression-protocol:compression-limit-exceeded`) and closes with **1009**. A compressed message that does not inflate, or is not UTF-8 for text, is `:error` with a `ws-protocol-error` and close **1007**; it no longer escapes into the read thread.

Server side (0.11.0): the H1 server reads frames with this backend's own reader, so a client's declared length past the limit closes with 1009 before anything is allocated ([#37](https://github.com/egao1980/ws-backend-websocket-driver/issues/37)). After the close handshake the server closes TCP first ([#36](https://github.com/egao1980/ws-backend-websocket-driver/issues/36)).

## Close handshake (0.11.0)

`ws:close` on a client sends a Close frame (code 1000 or the one given) and waits for the peer's Close, at most `:close-timeout` seconds (backend option, default 5; a client's `:close-timeout` from ws-protocol 0.8.0 wins; `nil` or `0`: no wait), then drops the connection. Before 0.11.0 the client sent no Close frame and dropped TCP at once. A close from a handler on the read thread sends the frame and does not wait.

**On the server (0.14.0, [#49](https://github.com/egao1980/ws-backend-websocket-driver/issues/49)).** `ws:close` sends the Close frame and returns; the peer has the same `:close-timeout` to answer it, then the connection is dropped, thread and socket with it (`nil` or `0`: right after the frame). A send that hangs on a peer that stopped reading is freed by the same bound and signals. On another HTTP server than the stack's the end comes at the next read timeout of its stream.

## A refused handshake (0.14.0)

A server that answers the opening handshake with another status than 101 is `ws-driver-handshake-error`: a `ws-protocol:ws-handshake-error`, and still a `ws-driver-connection-error`. `ws-handshake-error-status` is the status, `ws-handshake-error-answer` the start of the text (at most 4 KiB, read for at most 2 s, broken UTF-8 replaced; `nil` for none). The report shows the status only: the text is whatever the server wrote.

## websocket-driver client

The client is a subclass of websocket-driver's `client` (`change-class` of `make-client`'s result) with its own `start-connection`, `send` and `close-connection`; websocket-driver's methods are not redefined, so other websocket-driver clients in the image are untouched. The handshake headers are kept per connection (no global hook on `fast-http:make-parser`). The one websocket-driver internal still used is listed in `+internals+` (src/ssl-client-patch.lisp) and checked at load ([#35](https://github.com/egao1980/ws-backend-websocket-driver/issues/35)).

Stock websocket-driver `0.2.0` frees the per-connect `SSL_CTX` (`:auto-free-p t`)
and double-closes the SSL stream on the read thread — SIGSEGV against Node/Python
TLS ([fukamachi/websocket-driver#73](https://github.com/fukamachi/websocket-driver/issues/73)).
Here the context is freed once the SSL object holds its own reference (one per
connect, none leaked), and the stream is closed once.

Stock client `close-connection` also kills the read thread with
`bt2:destroy-thread`, an asynchronous unwind that can leave a malloc lock held
by a dead thread (#11: on macOS 26 the next `fork` dies with SIGKILL). Our
close is cooperative: it marks the client `:closed`, `shutdown(2)`s the
socket so the reader reads EOF, and waits up to
`ws-backend-websocket-driver:*read-thread-join-timeout*` (5 s) for it. The
reader closes the socket as it exits. A reader still inside a handler past the
timeout is never killed: close signals the warning `read-thread-join-timeout`
and returns.

## Install / test

CI: canned [`cl-repository`](https://github.com/egao1980/cl-repository) (`test-system.yml` / `setup-client` + `ci`). Deps from `ghcr.io/egao1980/cl-systems`.

```bash
(asdf:test-system "ws-backend-websocket-driver")

# WSS smoke:
WS_PROTOCOL_WSS=1 WS_PROTOCOL_WSS_CHILD=1 ros -e '(asdf:test-system "ws-backend-websocket-driver")'

# Clean-container OCI path (linux/amd64, no libssl-dev):
# ./scripts/smoke-wss-clean-container.sh
```

## Publish

Owning-repo canned [`publish-source.yml`](https://github.com/egao1980/cl-repository/blob/main/.github/workflows/publish-source.yml):

```bash
gh workflow run publish-checkout.yml -R egao1980/ws-backend-websocket-driver
```

## License

MIT — see [LICENSE](LICENSE).
