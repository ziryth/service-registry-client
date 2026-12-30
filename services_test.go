package registry

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
)

func testService(id string) Service {
	return Service{
		ID: id, Type: "worker", Address: "http://server-01:8080",
		OpenAPI: "/openapi.json", Metadata: map[string]string{"version": "1"},
	}
}

func TestRegistrationRequests(t *testing.T) {
	var puts, deletes atomic.Int32
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI != "/services/worker-01" {
			t.Errorf("unexpected target %s", r.RequestURI)
		}
		switch r.Method {
		case "PUT":
			if got := r.Header.Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q", got)
			}
			n := puts.Add(1)
			want := map[string]any{
				"type": "worker", "address": "http://server-01:8080", "openapi": "/openapi.json",
			}
			if n == 1 {
				want["metadata"] = map[string]any{"version": "1"}
			}
			body, err := io.ReadAll(r.Body)
			var got map[string]any
			if err != nil || json.Unmarshal(body, &got) != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("PUT %d: unexpected request body %s", n, body)
			}
			if n == 1 {
				w.WriteHeader(201)
				return
			}
		case "DELETE":
			deletes.Add(1)
		default:
			t.Errorf("unexpected method %s", r.Method)
		}
		w.WriteHeader(204)
	})

	service := testService("worker-01")
	for _, metadata := range []map[string]string{service.Metadata, nil, {}} {
		service.Metadata = metadata
		if err := client.Register(t.Context(), service); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := client.Deregister(t.Context(), service.ID); err != nil {
			t.Fatal(err)
		}
	}
	if puts.Load() != 3 || deletes.Load() != 2 {
		t.Fatalf("got %d PUTs and %d DELETEs", puts.Load(), deletes.Load())
	}
}

func TestInvalidInputNeverSent(t *testing.T) {
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("invalid input reached the registry")
	})
	for _, id := range []string{"", "..", "a/b", "a?b", "a#b", "-x", "a%2fb", strings.Repeat("x", 129)} {
		_, _, err := client.Lookup(t.Context(), id)
		if err == nil || client.Deregister(t.Context(), id) == nil || client.Register(t.Context(), testService(id)) == nil {
			t.Errorf("accepted invalid ID %q", id)
		}
	}
	service := testService("worker")
	service.Metadata["bad"] = "\xff"
	if err := client.Register(t.Context(), service); err == nil {
		t.Error("accepted invalid UTF-8 metadata")
	}
}

func TestRemoteDiscovery(t *testing.T) {
	worker := testService("worker-01")
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Errorf("unexpected method %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.RequestURI {
		case "/services/worker-01":
			json.NewEncoder(w).Encode(worker)
		case "/services/absent":
			w.WriteHeader(404)
		case "/services", "/services?type=worker":
			json.NewEncoder(w).Encode([]Service{worker})
		case "/services?type=Worker":
			io.WriteString(w, "[]")
		case "/services?type=a%26type%3Db":
			w.WriteHeader(400)
		default:
			t.Errorf("unexpected target %s", r.RequestURI)
		}
	})

	ctx := t.Context()
	got, found, err := client.Lookup(ctx, worker.ID)
	if err != nil || !found || !reflect.DeepEqual(got, worker) {
		t.Fatalf("lookup: %+v, %t, %v", got, found, err)
	}
	if _, found, err := client.Lookup(ctx, "absent"); err != nil || found {
		t.Fatalf("absent: found=%t, err=%v", found, err)
	}
	for _, filter := range []string{"", "worker"} {
		got, err := client.List(ctx, filter)
		if err != nil || !reflect.DeepEqual(got, []Service{worker}) {
			t.Errorf("list %q: %+v, %v", filter, got, err)
		}
	}
	if got, err := client.List(ctx, "Worker"); err != nil || got == nil || len(got) != 0 {
		t.Errorf("empty list: %+v, %v", got, err)
	}
	var p *Problem
	if _, err := client.List(ctx, "a&type=b"); !errors.As(err, &p) || p.Status != 400 {
		t.Errorf("bad filter: %v", err)
	}
}

func TestBadDiscoveryResponse(t *testing.T) {
	for _, body := range []string{"null", "[{}]", "[] []", "[", "not json"} {
		client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, body)
		})
		if got, err := client.List(t.Context(), ""); err == nil || got != nil {
			t.Errorf("accepted list %q", body)
		}
	}
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(testService("wrong"))
	})
	if _, found, err := client.Lookup(t.Context(), "worker"); err == nil || found {
		t.Error("accepted a response for the wrong instance")
	}
}
