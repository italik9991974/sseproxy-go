package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func waitFor(t *testing.T, rec *Recorder, want int64) Snapshot {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		snap := rec.Snapshot()
		if snap.Events >= want {
			return snap
		}
		if time.Now().After(deadline) {
			t.Fatalf("events = %d, want %d", snap.Events, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestProxyForwardsEvents(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		for i := 1; i <= 3; i++ {
			fmt.Fprintf(w, "event: tick\ndata: %d\n\n", i)
			flusher.Flush()
		}
	}))
	defer upstream.Close()

	rec := NewRecorder()
	proxy := httptest.NewServer(NewProxy(upstream.URL, rec, 0))
	defer proxy.Close()

	resp, err := http.Get(proxy.URL + "/stream")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type = %q", ct)
	}
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatalf("read: %v", err)
	}

	snap := waitFor(t, rec, 3)
	if snap.Streams != 1 {
		t.Fatalf("streams = %d, want 1", snap.Streams)
	}
	if snap.Recent[0].Path != "/stream" {
		t.Fatalf("path = %q", snap.Recent[0].Path)
	}
}

func TestProxyRejectsPost(t *testing.T) {
	rec := NewRecorder()
	proxy := httptest.NewServer(NewProxy("http://127.0.0.1:1", rec, 0))
	defer proxy.Close()

	resp, err := http.Post(proxy.URL+"/stream", "text/plain", nil)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestProxyReportsUpstreamFailure(t *testing.T) {
	rec := NewRecorder()
	proxy := httptest.NewServer(NewProxy("http://127.0.0.1:1", rec, 0))
	defer proxy.Close()

	resp, err := http.Get(proxy.URL + "/stream")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	if snap := rec.Snapshot(); snap.Failures != 1 {
		t.Fatalf("failures = %d, want 1", snap.Failures)
	}
}

func TestRecorderTracksDuration(t *testing.T) {
	rec := NewRecorder()
	stream := rec.Begin("/a")
	stream.Bytes(10)
	stream.Event()
	time.Sleep(5 * time.Millisecond)
	stream.Close()

	snap := rec.Snapshot()
	if snap.Events != 1 || snap.Streams != 1 || snap.Active != 0 {
		t.Fatalf("snapshot = %+v", snap)
	}
	if snap.Recent[0].DurationMS <= 0 {
		t.Fatalf("duration = %v", snap.Recent[0].DurationMS)
	}
}
