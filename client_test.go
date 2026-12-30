package registry

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newTestClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestRegistryAddress(t *testing.T) {
	for _, address := range []string{"http://localhost:8080", "https://registry/", "http://[::1]:8080"} {
		if _, err := NewClient(address); err != nil {
			t.Errorf("%q: %v", address, err)
		}
	}
	for _, address := range []string{
		"", "localhost:8080", "ftp://registry", "http://", "http://:80", "http://user@registry",
		"http://registry/path", "http://registry//", "http://registry?", "http://registry#",
		"http://[invalid]", "http://registry:", "http://registry:1:80", "http://registry:65536",
	} {
		if _, err := NewClient(address); err == nil {
			t.Errorf("accepted registry address %q", address)
		}
	}
}

func TestProblem(t *testing.T) {
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(409)
		// Network status wins even when a broken intermediary changes the body.
		w.Write([]byte(`{"type":"about:blank","status":503,"title":"Conflict","detail":"ID in use"}`))
	})
	err := client.Register(t.Context(), testService("worker"))
	var p *Problem
	if !errors.As(err, &p) || p.Status != 409 || p.Title != "Conflict" ||
		p.Type != "about:blank" || !strings.Contains(err.Error(), "ID in use") {
		t.Fatalf("unexpected problem: %v", err)
	}
}

func TestNoRedirect(t *testing.T) {
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/services/worker" {
			t.Errorf("followed redirect to %s", r.URL)
		}
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(307)
	})
	err := client.Register(t.Context(), testService("worker"))
	var p *Problem
	if !errors.As(err, &p) || p.Status != 307 {
		t.Fatalf("redirect: %v", err)
	}
}

func TestRequestCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("["))
		w.(http.Flusher).Flush()
		cancel()
		<-r.Context().Done()
	})
	if _, err := client.List(ctx, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("List returned %v, want cancellation", err)
	}
}
