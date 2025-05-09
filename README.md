# paywire-go

Small, dependency-free Go building blocks for persistent request/response connections: bounded length-prefixed binary frames and context-aware response correlation.

```sh
go get github.com/UkejeJoseph/paywire-go@v0.1.0
```

## Frame a stream

```go
framer, err := paywire.NewFramer(paywire.DefaultMaxFrameSize)
if err != nil { return err }
if err := framer.Write(conn, payload); err != nil { return err }
reply, err := framer.Read(conn)
```

Import `github.com/UkejeJoseph/paywire-go` as `paywire`. Frames contain a four-byte unsigned big-endian payload length followed by that many bytes. Zero-length and oversized frames fail before payload allocation. Fragmented reads, coalesced frames and short writes are handled. The configurable maximum is capped at 64 MiB; the suggested default is 1 MiB.

The caller owns connection authentication, TLS, deadlines, cancellation and serialized writes to the same stream. After a truncated frame or failed write, close the connection instead of guessing where the next message starts. Payload bytes remain opaque to the library.

## Correlate asynchronous replies

```go
pending, err := paywire.NewCorrelator[[]byte](128)
if err != nil { return err }
defer pending.Close()

ticket, err := pending.Register("peer-a:request-123")
if err != nil { return err }
defer ticket.Cancel()

// Register before sending. A reader calls this when the response arrives:
// pending.Resolve("peer-a:request-123", responsePayload)
response, err := ticket.Wait(ctx)
```

- Thread-safe registration and out-of-order completion.
- Duplicate IDs and capacity exhaustion return explicit errors.
- `Wait` respects context cancellation/deadlines and releases the slot.
- A stale ticket cannot cancel a later registration with the same ID.
- `Close` wakes outstanding waiters; late or duplicate responses return `false`.
- No timer goroutine or worker is created for each request. The caller must `Wait`, `Cancel`, `Resolve` or close the correlator to release registrations.

Correlation IDs must include the authenticated peer/tenant scope when necessary. Callers must prevent late responses for an old request from being mistaken for a new request using the same ID. The stale-ticket safeguard protects cancellation; it cannot distinguish identical IDs arriving on the wire. Use unique request IDs or an application-defined generation value.

## Scope

The library contains no vendor schemas, bank endpoints, payment posting, settlement logic or proprietary project sources. It does not provide a durable deduplication store, automatic retries, a TLS configuration, a connection pool, or exactly-once delivery. A returned response must still be authenticated and validated by the application.

The Go module targets Go 1.22+ syntax and was tested with Go 1.26.10. Use a supported, security-patched toolchain.

## Verify

```sh
go test ./...
go vet ./...
go test -run '^$' -fuzz '^FuzzReadFrame$' -fuzztime=5s
# With CGO and a supported C compiler:
go test -race ./...
```

MIT licensed. Copyright 2026 Joseph Ukeje.
