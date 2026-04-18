package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// GameEvent represents a sports score update
type GameEvent struct {
	GameID    string `json:"game_id"`
	HomeTeam  string `json:"home_team"`
	AwayTeam  string `json:"away_team"`
	HomeScore int    `json:"home_score"`
	AwayScore int    `json:"away_score"`
	GameClock string `json:"game_clock"`
	EventType string `json:"event_type"`
	ID        string `json:"-"`
}

// Client represents a connected SSE client
type Client struct {
	id           string
	ch           chan GameEvent
	games        map[string]bool
	lastEventID  string
}

// EventHistory stores recent events per game
type EventHistory struct {
	mu     sync.RWMutex
	events map[string][]GameEvent // game_id -> recent events
	latest map[string]GameEvent   // game_id -> latest state
	maxAge time.Duration
}

func NewEventHistory() *EventHistory {
	return &EventHistory{
		events:  make(map[string][]GameEvent),
		latest:  make(map[string]GameEvent),
		maxAge:  5 * time.Minute,
	}
}

func (h *EventHistory) Add(ev GameEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.latest[ev.GameID] = ev
	h.events[ev.GameID] = append(h.events[ev.GameID], ev)
	// Keep only last 5 minutes worth (approx 150 events at 2s interval)
	const maxEvents = 150
	if len(h.events[ev.GameID]) > maxEvents {
		h.events[ev.GameID] = h.events[ev.GameID][len(h.events[ev.GameID])-maxEvents:]
	}
}

func (h *EventHistory) GetLatest(gameID string) (GameEvent, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ev, ok := h.latest[gameID]
	return ev, ok
}

func (h *EventHistory) GetAfterID(gameID string, lastID string) []GameEvent {
	h.mu.RLock()
	defer h.mu.RUnlock()
	events := h.events[gameID]
	if len(events) == 0 || lastID == "" {
		return nil
	}
	for i, ev := range events {
		if ev.ID == lastID {
			if i+1 < len(events) {
				return events[i+1:]
			}
			return nil
		}
	}
	return nil
}

// Multiplexer manages clients and fan-out
type Multiplexer struct {
	mu            sync.RWMutex
	clients       map[string]*Client
	eventBus      chan GameEvent
	history       *EventHistory
	droppedEvents atomic.Int64
	eventsTotal   atomic.Int64
	startTime     time.Time
	activeGames   map[string]time.Time
	gamesMu       sync.RWMutex
	seqCounter    atomic.Int64
}

func NewMultiplexer() *Multiplexer {
	return &Multiplexer{
		clients:     make(map[string]*Client),
		eventBus:    make(chan GameEvent, 1024),
		history:     NewEventHistory(),
		startTime:   time.Now(),
		activeGames: make(map[string]time.Time),
	}
}

func (m *Multiplexer) generateEventID() string {
	seq := m.seqCounter.Add(1)
	return fmt.Sprintf("%d-%d", time.Now().UnixMilli(), seq)
}

func (m *Multiplexer) Register(c *Client) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.clients[c.id] = c
}

func (m *Multiplexer) Unregister(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.clients[id]; ok {
		close(c.ch)
		delete(m.clients, id)
	}
}

func (m *Multiplexer) FanOut() {
	for ev := range m.eventBus {
		ev.ID = m.generateEventID()
		m.history.Add(ev)
		m.eventsTotal.Add(1)
		m.gamesMu.Lock()
		m.activeGames[ev.GameID] = time.Now()
		m.gamesMu.Unlock()

		m.mu.RLock()
		for _, c := range m.clients {
			if c.games[ev.GameID] {
				select {
				case c.ch <- ev:
				default:
					m.droppedEvents.Add(1)
					log.Printf("[BACKPRESSURE] Dropped event for client %s game %s", c.id, ev.GameID)
				}
			}
		}
		m.mu.RUnlock()
	}
}

func (m *Multiplexer) ConnectedClients() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.clients)
}

func (m *Multiplexer) EventsPerSecond() float64 {
	elapsed := time.Since(m.startTime).Seconds()
	if elapsed == 0 {
		return 0
	}
	return float64(m.eventsTotal.Load()) / elapsed
}

// Stats response
type ActiveGame struct {
	GameID     string `json:"game_id"`
	LastUpdate string `json:"last_update"`
}

type StatsResponse struct {
	ConnectedClients int64        `json:"connected_clients"`
	EventsPerSecond  float64      `json:"events_per_second"`
	TotalDroppedEvents int64      `json:"total_dropped_events"`
	ActiveGames      []ActiveGame `json:"active_games"`
}

// Game definitions
var games = []struct {
	id   string
	home string
	away string
}{
	{"game-01", "Lakers", "Celtics"},
	{"game-02", "Warriors", "Bulls"},
	{"game-03", "Heat", "Bucks"},
	{"game-04", "Nets", "Knicks"},
	{"game-05", "Suns", "Mavs"},
}

func simulateGame(id, home, away string, bus chan<- GameEvent) {
	homeScore := 0
	awayScore := 0
	startTime := time.Now()
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	for {
		elapsed := time.Since(startTime)
		minutes := int(elapsed.Minutes()) % 48
		seconds := int(elapsed.Seconds()) % 60
		clock := fmt.Sprintf("Q%d %02d:%02d", (minutes/12)+1, 11-minutes%12, 59-seconds%60)

		eventTypes := []string{"field_goal", "three_pointer", "free_throw", "foul", "timeout", "score_update"}
		et := eventTypes[rng.Intn(len(eventTypes))]

		switch et {
		case "field_goal":
			if rng.Float32() < 0.5 {
				homeScore += 2
			} else {
				awayScore += 2
			}
		case "three_pointer":
			if rng.Float32() < 0.5 {
				homeScore += 3
			} else {
				awayScore += 3
			}
		case "free_throw":
			if rng.Float32() < 0.5 {
				homeScore++
			} else {
				awayScore++
			}
		}

		bus <- GameEvent{
			GameID:    id,
			HomeTeam:  home,
			AwayTeam:  away,
			HomeScore: homeScore,
			AwayScore: awayScore,
			GameClock: clock,
			EventType: et,
		}

		time.Sleep(time.Duration(1500+rng.Intn(1000)) * time.Millisecond)
	}
}

func writeSSEEvent(w http.ResponseWriter, eventType string, ev GameEvent) error {
	data, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", ev.ID, eventType, data)
	return err
}

func (m *Multiplexer) SSEHandler(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("X-Accel-Buffering", "no")

	// Parse game subscriptions
	gamesParam := r.URL.Query().Get("games")
	gameSet := make(map[string]bool)
	if gamesParam != "" {
		for _, g := range strings.Split(gamesParam, ",") {
			g = strings.TrimSpace(g)
			if g != "" {
				gameSet[g] = true
			}
		}
	} else {
		// Subscribe to all games
		for _, g := range games {
			gameSet[g.id] = true
		}
	}

	clientID := fmt.Sprintf("client-%d", time.Now().UnixNano())
	lastEventID := r.Header.Get("Last-Event-ID")

	client := &Client{
		id:          clientID,
		ch:          make(chan GameEvent, 64),
		games:       gameSet,
		lastEventID: lastEventID,
	}

	m.Register(client)
	defer m.Unregister(clientID)

	log.Printf("[CONNECT] Client %s subscribed to games: %v", clientID, gamesParam)

	// Send initial state for each subscribed game
	for gameID := range gameSet {
		if ev, ok := m.history.GetLatest(gameID); ok {
			ev.ID = m.generateEventID()
			if err := writeSSEEvent(w, "initial_state", ev); err != nil {
				return
			}
		}
	}

	// Replay missed events if Last-Event-ID provided
	if lastEventID != "" {
		for gameID := range gameSet {
			missed := m.history.GetAfterID(gameID, lastEventID)
			for _, ev := range missed {
				if err := writeSSEEvent(w, "score_update", ev); err != nil {
					return
				}
			}
		}
	}

	flusher.Flush()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	ctx := r.Context()
	for {
		select {
		case <-ctx.Done():
			log.Printf("[DISCONNECT] Client %s disconnected", clientID)
			return
		case ev, ok := <-client.ch:
			if !ok {
				return
			}
			if err := writeSSEEvent(w, "score_update", ev); err != nil {
				return
			}
			flusher.Flush()
		case <-heartbeat.C:
			fmt.Fprintf(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

func (m *Multiplexer) StatsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	m.gamesMu.RLock()
	var activeGames []ActiveGame
	for id, t := range m.activeGames {
		activeGames = append(activeGames, ActiveGame{
			GameID:     id,
			LastUpdate: t.UTC().Format(time.RFC3339),
		})
	}
	m.gamesMu.RUnlock()

	resp := StatsResponse{
		ConnectedClients:   int64(m.ConnectedClients()),
		EventsPerSecond:    m.EventsPerSecond(),
		TotalDroppedEvents: m.droppedEvents.Load(),
		ActiveGames:        activeGames,
	}

	json.NewEncoder(w).Encode(resp)
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	if _, err := strconv.Atoi(port); err != nil {
		log.Fatalf("Invalid PORT: %s", port)
	}

	mux := NewMultiplexer()

	// Start fan-out goroutine
	go mux.FanOut()

	// Start game producers
	for _, g := range games {
		go simulateGame(g.id, g.home, g.away, mux.eventBus)
	}
	log.Printf("Started %d game producers", len(games))

	// Wait briefly so history is populated before serving
	time.Sleep(200 * time.Millisecond)

	http.HandleFunc("/events", mux.SSEHandler)
	http.HandleFunc("/stats", mux.StatsHandler)
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	// Serve frontend static files
	fs := http.FileServer(http.Dir("/app/frontend"))
	http.Handle("/", fs)

	log.Printf("SSE Sports Feed server listening on :%s", port)
	if err := http.ListenAndServe(":"+port, nil); err != nil {
		log.Fatal(err)
	}
}
