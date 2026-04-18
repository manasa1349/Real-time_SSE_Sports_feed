package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestEventHistory(t *testing.T) {
	h := NewEventHistory()

	ev := GameEvent{
		ID:        "ts-1",
		GameID:    "game-01",
		HomeTeam:  "Lakers",
		AwayTeam:  "Celtics",
		HomeScore: 10,
		AwayScore: 8,
		GameClock: "Q1 10:00",
		EventType: "score_update",
	}
	h.Add(ev)

	latest, ok := h.GetLatest("game-01")
	if !ok {
		t.Fatal("expected latest event to exist")
	}
	if latest.HomeScore != 10 {
		t.Errorf("expected HomeScore=10, got %d", latest.HomeScore)
	}

	// Non-existent game
	_, ok2 := h.GetLatest("game-99")
	if ok2 {
		t.Error("expected no latest for game-99")
	}
}

func TestEventHistoryReplay(t *testing.T) {
	h := NewEventHistory()

	for i := 0; i < 5; i++ {
		ev := GameEvent{
			ID:        strings.Repeat("0", 10) + string(rune('0'+i)),
			GameID:    "game-01",
			HomeScore: i,
		}
		ev.ID = strings.Repeat("0", 9) + string(rune('0'+i))
		h.Add(ev)
	}

	missed := h.GetAfterID("game-01", h.events["game-01"][1].ID)
	if len(missed) != 3 {
		t.Errorf("expected 3 missed events after index 1, got %d", len(missed))
	}
}

func TestStatsEndpoint(t *testing.T) {
	m := NewMultiplexer()
	go m.FanOut()

	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	rec := httptest.NewRecorder()
	m.StatsHandler(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", rec.Code)
	}

	var resp StatsResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("failed to decode stats: %v", err)
	}

	if resp.ConnectedClients != 0 {
		t.Errorf("expected 0 clients initially, got %d", resp.ConnectedClients)
	}
}

func TestClientRegistration(t *testing.T) {
	m := NewMultiplexer()
	go m.FanOut()

	c := &Client{
		id:    "test-client-1",
		ch:    make(chan GameEvent, 10),
		games: map[string]bool{"game-01": true},
	}
	m.Register(c)

	if m.ConnectedClients() != 1 {
		t.Errorf("expected 1 client, got %d", m.ConnectedClients())
	}

	m.Unregister(c.id)

	if m.ConnectedClients() != 0 {
		t.Errorf("expected 0 clients after unregister, got %d", m.ConnectedClients())
	}
}

func TestFanOutFiltering(t *testing.T) {
	m := NewMultiplexer()
	go m.FanOut()

	c1 := &Client{id: "c1", ch: make(chan GameEvent, 10), games: map[string]bool{"game-01": true}}
	c2 := &Client{id: "c2", ch: make(chan GameEvent, 10), games: map[string]bool{"game-02": true}}
	m.Register(c1)
	m.Register(c2)
	defer m.Unregister(c1.id)
	defer m.Unregister(c2.id)

	m.eventBus <- GameEvent{GameID: "game-01", HomeScore: 5}

	select {
	case ev := <-c1.ch:
		if ev.GameID != "game-01" {
			t.Errorf("c1 got wrong game: %s", ev.GameID)
		}
	case <-time.After(200 * time.Millisecond):
		t.Error("c1 did not receive event for game-01")
	}

	select {
	case <-c2.ch:
		t.Error("c2 should not receive game-01 event")
	case <-time.After(100 * time.Millisecond):
		// correct: c2 received nothing
	}
}

func TestBackpressureDropsEvent(t *testing.T) {
	m := NewMultiplexer()
	go m.FanOut()

	// Buffer of 1 to simulate full client
	c := &Client{id: "slow", ch: make(chan GameEvent, 1), games: map[string]bool{"game-01": true}}
	m.Register(c)
	defer m.Unregister(c.id)

	// Fill the buffer first
	c.ch <- GameEvent{GameID: "game-01"}

	// Send another event - should be dropped
	m.eventBus <- GameEvent{GameID: "game-01", HomeScore: 99}
	time.Sleep(100 * time.Millisecond)

	if m.droppedEvents.Load() == 0 {
		t.Error("expected at least one dropped event due to full buffer")
	}
}

func TestSSEHeaders(t *testing.T) {
	m := NewMultiplexer()
	go m.FanOut()

	req := httptest.NewRequest(http.MethodGet, "/events?games=game-01", nil)
	rec := httptest.NewRecorder()

	// Run handler in goroutine and cancel after brief period
	done := make(chan struct{})
	go func() {
		m.SSEHandler(rec, req)
		close(done)
	}()
	time.Sleep(50 * time.Millisecond)
	// Cancel context by closing (simulate disconnect)

	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Errorf("expected Content-Type text/event-stream, got %s", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("expected Cache-Control no-cache, got %s", cc)
	}
}
