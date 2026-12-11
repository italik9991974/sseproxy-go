package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMultiLineEventCountsOnce(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "event: note\ndata: first\ndata: second\n\n")
		w.(http.Flusher).Flush()
	}))
	defer upstream.Close()

	rec := NewRecorder()
	proxy := httptest.NewServer(NewProxy(upstream.URL, rec, 0))
	defer proxy.Close()

	resp, err := http.Get(proxy.URL + "/stream")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(body) != "event: note\ndata: first\ndata: second\n\n" {
		t.Fatalf("body = %q", body)
	}
	waitFor(t, rec, 1)
	if snap := rec.Snapshot(); snap.Events != 1 {
		t.Fatalf("events = %d, want 1", snap.Events)
	}
}
