package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// StreamStats is the exported view of a single proxied connection.
type StreamStats struct {
	Path       string    `json:"path"`
	Events     int64     `json:"events"`
	Bytes      int64     `json:"bytes"`
	StartedAt  time.Time `json:"started_at"`
	DurationMS float64   `json:"duration_ms"`
	Active     bool      `json:"active"`
	Error      string    `json:"error,omitempty"`
}

// Snapshot is the payload served from the stats endpoint.
type Snapshot struct {
	GeneratedAt time.Time     `json:"generated_at"`
	Streams     int           `json:"streams"`
	Active      int           `json:"active"`
	Events      int64         `json:"events"`
	Failures    int64         `json:"failures"`
	Recent      []StreamStats `json:"recent"`
}

// Recorder keeps counters for every stream the proxy has seen.
type Recorder struct {
	mu       sync.Mutex
	entries  []*StreamStats
	events   int64
	failures int64
}

// NewRecorder returns an empty recorder.
func NewRecorder() *Recorder {
	return &Recorder{}
}

// Begin registers an active stream and returns a handle for it.
func (r *Recorder) Begin(path string) *Stream {
	entry := &StreamStats{Path: path, StartedAt: time.Now().UTC(), Active: true}
	r.mu.Lock()
	r.entries = append(r.entries, entry)
	r.mu.Unlock()
	return &Stream{rec: r, entry: entry}
}

// Fail records a stream that never reached the upstream.
func (r *Recorder) Fail(path string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures++
	r.entries = append(r.entries, &StreamStats{
		Path:      path,
		StartedAt: time.Now().UTC(),
		Error:     "upstream failure",
	})
}

// Snapshot copies the current counters into a plain struct.
func (r *Recorder) Snapshot() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	snap := Snapshot{
		GeneratedAt: time.Now().UTC(),
		Streams:     len(r.entries),
		Events:      r.events,
		Failures:    r.failures,
		Recent:      make([]StreamStats, 0, 20),
	}
	for _, entry := range r.entries {
		if entry.Active {
			snap.Active++
		}
	}
	start := len(r.entries) - 20
	if start < 0 {
		start = 0
	}
	for _, entry := range r.entries[start:] {
		snap.Recent = append(snap.Recent, *entry)
	}
	return snap
}

// Handler serves the JSON snapshot.
func (r *Recorder) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		if err := enc.Encode(r.Snapshot()); err != nil {
			return
		}
	}
}

// Stream is the live handle used by the proxy while copying events.
type Stream struct {
	rec   *Recorder
	entry *StreamStats
}

// Event records one complete SSE event.
func (s *Stream) Event() {
	s.rec.mu.Lock()
	s.entry.Events++
	s.rec.events++
	s.rec.mu.Unlock()
}

// Bytes records the size of a forwarded line.
func (s *Stream) Bytes(n int) {
	s.rec.mu.Lock()
	s.entry.Bytes += int64(n)
	s.rec.mu.Unlock()
}

// Note attaches an error message to the stream.
func (s *Stream) Note(msg string) {
	s.rec.mu.Lock()
	s.entry.Error = msg
	s.rec.mu.Unlock()
}

// Close finalises the duration and marks the stream inactive.
func (s *Stream) Close() {
	s.rec.mu.Lock()
	defer s.rec.mu.Unlock()
	if !s.entry.Active {
		return
	}
	s.entry.Active = false
	s.entry.DurationMS = float64(time.Since(s.entry.StartedAt).Microseconds()) / 1000
}
