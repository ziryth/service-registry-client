package registry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestMaintainRenewsImmutableRegistration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	service := testService("worker")
	want, err := encodeRegistration(service)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != string(want) || r.Method != "PUT" || r.URL.Path != "/services/worker" {
			t.Errorf("unexpected renewal: %s %s %s", r.Method, r.URL, body)
		}
		switch calls.Add(1) {
		case 1:
			w.WriteHeader(201)
		case 2:
			w.WriteHeader(204)
		default:
			w.WriteHeader(409)
		}
	})
	client.OnError = func(err error) { t.Errorf("permanent failure was retried: %v", err) }
	err = client.maintain(ctx, service, time.Millisecond)
	var p *Problem
	if !errors.As(err, &p) || p.Status != 409 || calls.Load() != 3 {
		t.Fatalf("after %d requests: %v", calls.Load(), err)
	}
}

func TestMaintainRetriesAndKeepsOriginalMetadata(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	service := testService("worker")
	want, _ := encodeRegistration(service)
	var calls atomic.Int32
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != "PUT" || string(body) != string(want) {
			t.Errorf("unexpected request: %s %s", r.Method, body)
		}
		if calls.Add(1) == 1 {
			http.Error(w, "unavailable", 503)
			return
		}
		w.WriteHeader(204)
		cancel()
	})
	notifications := 0
	client.OnError = func(err error) {
		var p *Problem
		if !errors.As(err, &p) || p.Status != 503 {
			t.Errorf("OnError: %v", err)
		}
		notifications++
		service.Metadata["version"] = "2"
	}
	err := client.Maintain(ctx, service)
	if !errors.Is(err, context.Canceled) || notifications != 1 || calls.Load() != 2 {
		t.Fatalf("Maintain: %v, %d notifications, %d calls", err, notifications, calls.Load())
	}
}

func TestCancellationDuringBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
	})
	client.OnError = func(error) { cancel() }
	if err := client.Maintain(ctx, testService("worker")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRetryable(t *testing.T) {
	for _, err := range []error{context.DeadlineExceeded, io.EOF, io.ErrUnexpectedEOF, &Problem{Status: 500}} {
		if !retryable(err) {
			t.Errorf("expected retry for %v", err)
		}
	}
	for _, err := range []error{context.Canceled, errors.New("bad stream"), &Problem{Status: 400}, &Problem{Status: 409}} {
		if retryable(err) {
			t.Errorf("unexpected retry for %v", err)
		}
	}
}
