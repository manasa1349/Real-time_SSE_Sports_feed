# Real-Time SSE Sports Score Feed Multiplexer

A high-performance, real-time sports score aggregator built with **Go** using Server-Sent Events (SSE). It simulates 5 live basketball games and fans out score updates to multiple concurrent browser clients with backpressure handling, event history, and replay support.

---

## Architecture

```
Data Producers (5 goroutines)
        │
        ▼  (buffered channel, 1024)
    Event Bus
        │
        ▼
   Fan-Out Loop (goroutine)
        │
   ┌────┴──────────────────────┐
   │  Client Registry (RWMutex) │
   │  ┌──────┐ ┌──────┐        │
   │  │ C1   │ │ C2   │  ...   │
   │  │ buf  │ │ buf  │        │
   └──┴──────┴─┴──────┴────────┘
        │           │
   SSE stream   SSE stream
   (HTTP/1.1)   (HTTP/1.1)
        │
   Frontend (EventSource API)
```

**Key design decisions:**

- **In-process buffered channels** — no external broker needed; zero network overhead for fan-out
- **Per-client buffered channel (64 events)** — non-blocking fan-out; slow clients drop events instead of blocking producers
- **`sync.RWMutex`-protected client map** — safe concurrent reads during fan-out, exclusive writes on connect/disconnect
- **Ring-buffer-style event history (last 150 events per game)** — supports `Last-Event-ID` replay
- **15-second heartbeat comments** — keeps idle connections alive through proxies and load balancers

---

## Quick Start

### Prerequisites
- Docker + Docker Compose

### Run

```bash
# 1. Clone / extract the project
cd sse-sports-feed

# 2. Copy environment config
cp .env.example .env

# 3. Start everything
docker-compose up --build

# 4. Open browser
open http://localhost:8080
```

The service becomes healthy when `GET http://localhost:8080/stats` returns 200.

---

## Endpoints

### `GET /events?games=game-01,game-02`
SSE stream. Streams `initial_state` + `score_update` events.

**Response headers:**
```
Content-Type: text/event-stream
Cache-Control: no-cache
Connection: keep-alive
```

**Event format:**
```
id: 1713456000000-42
event: score_update
data: {"game_id":"game-01","home_team":"Lakers","away_team":"Celtics","home_score":87,"away_score":81,"game_clock":"Q3 05:22","event_type":"field_goal"}

```

**Heartbeat (every 15s):**
```
: ping

```

**Query parameters:**
| Param | Description |
|-------|-------------|
| `games` | Comma-separated list of game IDs to subscribe to. Omit to subscribe to all. |

**Request headers:**
| Header | Description |
|--------|-------------|
| `Last-Event-ID` | If provided, server replays all events after this ID before resuming live feed. |

---

### `GET /stats`
Returns real-time service metrics.

```json
{
  "connected_clients": 3,
  "events_per_second": 2.46,
  "total_dropped_events": 0,
  "active_games": [
    { "game_id": "game-01", "last_update": "2026-04-18T12:34:56Z" },
    ...
  ]
}
```

### `GET /health`
Simple health probe. Returns `200 ok`.

---

## Game IDs

| ID | Home | Away |
|----|------|------|
| `game-01` | Lakers | Celtics |
| `game-02` | Warriors | Bulls |
| `game-03` | Heat | Bucks |
| `game-04` | Nets | Knicks |
| `game-05` | Suns | Mavs |

---

## Testing

Unit and integration tests are in `server/main_test.go`. They cover:

- Event history add / retrieve
- `Last-Event-ID` replay filtering
- Client registration / unregistration
- Fan-out filtering (clients only receive subscribed games)
- Backpressure: dropped events when client buffer is full
- SSE response headers

Run inside Docker:

```bash
docker-compose run --rm app sh -c "cd /build && go test -v ./..."
```

Or locally (requires Go 1.21+):

```bash
cd server
go test -v ./...
```

---

## Environment Variables

See `.env.example`:

| Variable | Default | Description |
|----------|---------|-------------|
| `PORT` | `8080` | Port the HTTP server listens on |

---

## Project Structure

```
sse-sports-feed/
├── docker-compose.yml       # Orchestration
├── .env.example             # Environment variable documentation
├── README.md
├── server/
│   ├── Dockerfile           # Multi-stage Go build
│   ├── go.mod
│   ├── main.go              # All backend logic
│   └── main_test.go         # Unit + integration tests
└── frontend/
    └── index.html           # Scoreboard UI (EventSource API)
```

---

## How Backpressure Works

Each client gets a **buffered channel of 64 events**. The fan-out loop uses a non-blocking `select`:

```go
select {
case c.ch <- ev:
    // delivered
default:
    // buffer full — drop and count
    m.droppedEvents.Add(1)
}
```

This guarantees the fan-out loop is never blocked by a slow client. Fast clients are unaffected.

---

## How Event Replay Works

Every event gets a monotonic ID: `<unix_ms>-<sequence>`. The server keeps the last 150 events per game in memory.

When a client reconnects with `Last-Event-ID: <id>`, the server:
1. Finds that event ID in the history buffer
2. Streams all subsequent events immediately
3. Then resumes the live feed

This matches the native `EventSource` reconnect behaviour — the browser sends `Last-Event-ID` automatically.
