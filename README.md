# sseproxy-go

`sseproxy` is a small reverse proxy for server-sent event streams. It forwards the upstream response line by line, counts the events that cross the wire, and exposes how long each stream stayed open as JSON.

## Quick start

```sh
git clone https://github.com/italik9991974/sseproxy-go
cd sseproxy-go
go build -o sseproxy .
./sseproxy --listen :8080 --upstream http://localhost:9000/events
```

Open a consumer against the proxy:

```sh
curl -N http://localhost:8080/stream
```

```
event: tick
data: {"seq":1}

event: tick
data: {"seq":2}
```

While that stream is still open, read the counters:

```sh
curl -s http://localhost:8080/stats
```

```json
{
  "generated_at": "2025-02-11T09:14:03Z",
  "streams": 1,
  "active": 1,
  "events": 2,
  "failures": 0,
  "recent": [
    {
      "path": "/stream",
      "events": 2,
      "bytes": 62,
      "started_at": "2025-02-11T09:13:58Z",
      "duration_ms": 5012,
      "active": true
    }
  ]
}
```

## How it works

The handler opens one upstream request per downstream connection, copies every line to the client, and flushes after each write so consumers see events immediately. A blank line closes an SSE event; the recorder counts it once no matter how many `data:` lines it carried.

Only `GET` is accepted. Upstream failures return `502` and bump the `failures` counter.

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `--listen` | `:8080` | address the proxy binds |
| `--upstream` | required | upstream SSE endpoint |
| `--stats-path` | `/stats` | where the JSON snapshot lives |
| `--timeout` | `0` | upstream response timeout, `0` disables |

## Output format

The snapshot lists the twenty most recent streams with `path`, `events`, `bytes`, `started_at`, `duration_ms`, `active`, and an optional `error`. Totals cover the lifetime of the process.

## Development and tests

```sh
gofmt -l .
go vet ./...
go test ./...
```

Tests start an `httptest` upstream and check forwarding, method rejection, failure accounting, and duration tracking.

## Limitations

Counters live in memory and reset on restart. The proxy does not reconnect to a dropped upstream and does not inspect or rewrite event payloads.

## License

MIT, see LICENSE.
