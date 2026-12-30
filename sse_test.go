package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

const emptySnapshot = "event: SNAPSHOT\ndata: []\n\n"

func TestEventStream(t *testing.T) {
	worker := testService("worker")
	worker.Metadata["note"] = "line one\n\nevent: fake"
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.RequestURI != "/events" || r.Header.Get("Accept") != "text/event-stream" ||
			r.Header.Get("Last-Event-ID") != "" {
			t.Errorf("unexpected subscription: %s %s %v", r.Method, r.URL, r.Header)
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=UTF-8")
		io.WriteString(w, ": keepalive\r\n\r\nevent:SNAPSHOT\r\ndata: [\r\ndata:]\r\n\r\n")
		body, _ := json.Marshal(worker)
		for _, kind := range []string{"SERVICE_ADDED", "SERVICE_UPDATED", "SERVICE_REMOVED", "SERVICE_EXPIRED"} {
			fmt.Fprintf(w, ": keepalive\n\nevent: %s\ndata: %s\n\n", kind, body)
		}
	})
	sub, err := client.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	initial, err := sub.Next()
	if err != nil || initial.Type != Snapshot || initial.Services == nil || len(initial.Services) != 0 {
		t.Fatalf("snapshot: %+v, %v", initial, err)
	}
	for _, kind := range []EventType{ServiceAdded, ServiceUpdated, ServiceRemoved, ServiceExpired} {
		got, err := sub.Next()
		if err != nil || got.Type != kind || !reflect.DeepEqual(got.Service, worker) {
			t.Fatalf("want %s, got %+v, %v", kind, got, err)
		}
		got.Service.Metadata["version"] = "local"
	}
	if _, err := sub.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected end of stream, got %v", err)
	}
}

func TestLargeSnapshot(t *testing.T) {
	var services []Service
	for i := range 100 {
		service := testService(fmt.Sprintf("worker-%03d", i))
		service.Metadata["large"] = strings.Repeat("x", 1024)
		services = append(services, service)
	}
	body, err := json.Marshal(services)
	if err != nil {
		t.Fatal(err)
	}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "event: SNAPSHOT\ndata: %s\n\n", body)
	})
	sub, err := client.Subscribe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	event, err := sub.Next()
	if err != nil || event.Type != Snapshot || !reflect.DeepEqual(event.Services, services) {
		t.Fatalf("large snapshot: got %d services, %v", len(event.Services), err)
	}
}

func TestInvalidStream(t *testing.T) {
	for _, tc := range []struct {
		name, stream string
		truncated    bool
	}{
		{"missing snapshot", "event: SERVICE_ADDED\ndata: {}\n\n", false},
		{"invalid JSON", "event: SNAPSHOT\ndata: [\n\n", false},
		{"null", "event: SNAPSHOT\ndata: null\n\n", false},
		{"partial service", "event: SNAPSHOT\ndata: [{}]\n\n", false},
		{"truncated", "event: SNAPSHOT\ndata: []\n", true},
		{"duplicate snapshot", emptySnapshot + emptySnapshot, false},
		{"invalid change", emptySnapshot + "event: SERVICE_UPDATED\ndata: null\n\n", false},
		{"unknown change", emptySnapshot + "event: NEW_TYPE\ndata: {}\n\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, tc.stream)
			})
			sub, err := client.Subscribe(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			if strings.HasPrefix(tc.stream, emptySnapshot) {
				if _, err := sub.Next(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := sub.Next(); err == nil || retryable(err) != tc.truncated {
				t.Fatalf("unexpected stream error: %v", err)
			}
		})
	}
}

func TestSubscriptionResponse(t *testing.T) {
	for _, contentType := range []string{"application/json", "text/event-stream; charset=latin1"} {
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", contentType)
		})
		if sub, err := client.Subscribe(t.Context()); err == nil {
			sub.Close()
			t.Errorf("accepted %q", contentType)
		}
	}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "unavailable", 503)
	})
	var p *Problem
	if _, err := client.Subscribe(t.Context()); !errors.As(err, &p) || p.Status != 503 {
		t.Fatalf("expected 503 problem, got %v", err)
	}
}

func TestStreamTimeouts(t *testing.T) {
	for _, phase := range []string{"connect", "idle"} {
		t.Run(phase, func(t *testing.T) {
			client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				if phase == "idle" {
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, emptySnapshot)
					w.(http.Flusher).Flush()
				}
				<-r.Context().Done()
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if phase == "connect" {
				_, err := client.subscribe(ctx, 25*time.Millisecond, time.Second)
				if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
					t.Fatalf("connect timeout: %v, parent: %v", err, ctx.Err())
				}
				return
			}
			sub, err := client.subscribe(ctx, time.Second, 25*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			defer sub.Close()
			if _, err := sub.Next(); err != nil {
				t.Fatal(err)
			}
			if _, err := sub.Next(); !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
				t.Fatalf("idle timeout: %v, parent: %v", err, ctx.Err())
			}
		})
	}
}

func TestCloseInterruptsNext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	finished := make(chan struct{})
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(finished)
	})
	sub, err := client.Subscribe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := sub.Next()
		done <- err
	}()
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Next after Close: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Next did not return")
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("server kept the subscription open")
	}
}
