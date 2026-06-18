package main

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// Proxy forwards one upstream SSE stream to each connected client.
type Proxy struct {
	Upstream string
	Client   *http.Client
	Recorder *Recorder
}

// NewProxy builds a proxy for the given upstream endpoint.
func NewProxy(upstream string, rec *Recorder, timeout time.Duration) *Proxy {
	return &Proxy{
		Upstream: upstream,
		Recorder: rec,
		Client:   &http.Client{Timeout: timeout},
	}
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.Upstream, nil)
	if err != nil {
		http.Error(w, "bad upstream", http.StatusInternalServerError)
		return
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := p.Client.Do(req)
	if err != nil {
		p.Recorder.Fail(r.URL.Path)
		http.Error(w, "upstream unavailable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		p.Recorder.Fail(r.URL.Path)
		http.Error(w, "upstream rejected the stream", http.StatusBadGateway)
		return
	}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	stream := p.Recorder.Begin(r.URL.Path)
	defer stream.Close()

	if err := copyEvents(w, flusher, resp.Body, stream); err != nil && !errors.Is(err, io.EOF) {
		stream.Note(err.Error())
	}
}

func copyEvents(w http.ResponseWriter, flusher http.Flusher, body io.Reader, stream *Stream) error {
	reader := bufio.NewReader(body)
	pending := false
	for {
		line, err := reader.ReadString('\n')
		if line != "" {
			stream.Bytes(len(line))
			if _, werr := io.WriteString(w, line); werr != nil {
				return werr
			}
			flusher.Flush()
			trimmed := strings.TrimRight(line, "\r\n")
			switch {
			case trimmed == "":
				if pending {
					stream.Event()
					pending = false
				}
			case strings.HasPrefix(trimmed, "data:"):
				pending = true
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}
