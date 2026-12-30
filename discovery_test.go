package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

func TestDiscoveryChanges(t *testing.T) {
	var d Discovery
	if got, connected := d.List(""); got == nil || len(got) != 0 || connected {
		t.Fatalf("initial view: %v, connected=%t", got, connected)
	}
	a, b := testService("a"), testService("b")
	b.Type = "api"
	d.apply(Event{Type: Snapshot, Services: []Service{b}})
	d.apply(Event{Type: ServiceAdded, Service: a})

	got, connected := d.List("")
	if !connected || !reflect.DeepEqual(got, []Service{a, b}) {
		t.Fatalf("list: %+v, connected=%t", got, connected)
	}
	got[0].Metadata["version"] = "modified"
	worker, found, connected := d.Lookup("a")
	if !connected || !found || worker.Metadata["version"] != "1" {
		t.Fatalf("lookup after list: %+v, %t, %t", worker, found, connected)
	}
	worker.Metadata["version"] = "also modified"
	if got, _ := d.List("worker"); len(got) != 1 || got[0].Metadata["version"] != "1" {
		t.Fatalf("unexpected filtered view: %+v", got)
	}

	a.Metadata = map[string]string{"new": "replacement"}
	d.apply(Event{Type: ServiceUpdated, Service: a})
	if got, found, _ := d.Lookup("a"); !found || !reflect.DeepEqual(got, a) {
		t.Fatalf("update did not replace metadata: %+v", got)
	}
	d.apply(Event{Type: ServiceRemoved, Service: a})
	d.apply(Event{Type: ServiceExpired, Service: b})
	if got, connected := d.List(""); !connected || len(got) != 0 {
		t.Fatalf("remaining services: %+v, connected=%t", got, connected)
	}
}

func TestDiscoveryReconnect(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var d Discovery
	var connections atomic.Int32
	reconnected := make(chan struct{})
	sendSnapshot := make(chan struct{})
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch connections.Add(1) {
		case 1:
			worker, _ := json.Marshal(testService("worker"))
			fmt.Fprintf(w, "%sevent: SERVICE_ADDED\ndata: %s\n\n", emptySnapshot, worker)
			// A clean EOF is still an outage for a managed subscription.
		case 2:
			w.(http.Flusher).Flush()
			close(reconnected)
			select {
			case <-sendSnapshot:
				io.WriteString(w, emptySnapshot)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
			case <-r.Context().Done():
			}
		default:
			t.Error("unexpected extra connection")
		}
	})
	client.OnError = func(err error) {
		// The callback may inspect the view; it must not run under d.mu.
		if _, found, connected := d.Lookup("worker"); !found || connected || !errors.Is(err, io.EOF) {
			t.Errorf("on disconnect: found=%t, connected=%t, error=%v", found, connected, err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx, client) }()

	select {
	case <-reconnected:
	case err := <-done:
		t.Fatalf("Run stopped: %v", err)
	case <-ctx.Done():
		t.Fatal("no reconnection")
	}
	if err := d.Run(ctx, client); err == nil {
		t.Fatal("allowed concurrent Run calls")
	}
	if list, connected := d.List(""); connected || len(list) != 1 || list[0].ID != "worker" {
		t.Fatalf("stale view: %v, connected=%t", list, connected)
	}
	close(sendSnapshot)
	for {
		if list, connected := d.List(""); connected {
			if len(list) != 0 {
				t.Fatalf("empty snapshot kept stale services: %v", list)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("replacement snapshot not published")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not stop on cancellation")
	}
	if _, connected := d.List(""); connected {
		t.Fatal("discovery still connected after cancellation")
	}
}

func TestDiscoveryTerminalFailure(t *testing.T) {
	var d Discovery
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		worker, _ := json.Marshal(testService("worker"))
		fmt.Fprintf(w, "event: SNAPSHOT\ndata: [%s]\n\nevent: SERVICE_UPDATED\ndata: {}\n\n", worker)
	})
	client.OnError = func(err error) { t.Errorf("retried malformed change: %v", err) }
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := d.Run(ctx, client); err == nil || ctx.Err() != nil {
		t.Fatalf("Run: %v", err)
	}
	if _, found, connected := d.Lookup("worker"); !found || connected {
		t.Fatalf("expected stale service, got found=%t, connected=%t", found, connected)
	}
}
