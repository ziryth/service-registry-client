package registry

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"
)

// Discovery maintains a queryable view of the last known services. Its zero
// value is ready to use. Do not copy a Discovery after first use.
type Discovery struct {
	mu        sync.Mutex
	services  map[string]Service
	running   bool
	connected bool
}

// Run keeps the view up to date until cancellation or a permanent error.
// It returns ctx.Err() on cancellation. Only one Run may be active at a time.
// A disconnect preserves the last view but marks it stale until a new snapshot.
func (d *Discovery) Run(ctx context.Context, client *Client) error {
	d.mu.Lock()
	if d.running {
		d.mu.Unlock()
		return errors.New("discovery is already running")
	}
	d.running = true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.running = false
		d.connected = false
		d.mu.Unlock()
	}()

	var delay time.Duration
	for {
		sub, err := client.Subscribe(ctx)
		if err == nil {
			for {
				var event Event
				event, err = sub.Next()
				if err != nil {
					break
				}
				d.apply(event)
				delay = 0
			}
			d.mu.Lock()
			d.connected = false
			d.mu.Unlock()
			sub.Close()
		}
		if err := client.retry(ctx, err, &delay); err != nil {
			return err
		}
	}
}

// Run is the only writer and transfers ownership of each decoded event here.
// Never merge a new snapshot with stale services from a previous connection.
func (d *Discovery) apply(event Event) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch event.Type {
	case Snapshot:
		d.services = make(map[string]Service, len(event.Services))
		for _, service := range event.Services {
			d.services[service.ID] = service
		}
		d.connected = true
	case ServiceAdded, ServiceUpdated:
		d.services[event.Service.ID] = event.Service
	case ServiceRemoved, ServiceExpired:
		delete(d.services, event.Service.ID)
	}
}

// Lookup returns a caller-owned instance and the connection state at the
// same instant. When disconnected, even a successful lookup may be stale.
func (d *Discovery) Lookup(id string) (service Service, found, connected bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	service, found = d.services[id]
	service.Metadata = maps.Clone(service.Metadata)
	return service, found, d.connected
}

// List returns caller-owned instances sorted by ID. An empty type matches all
// types. connected is false before the first snapshot and during outages.
func (d *Discovery) List(serviceType string) (services []Service, connected bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	services = make([]Service, 0, len(d.services))
	for _, service := range d.services {
		if serviceType == "" || service.Type == serviceType {
			service.Metadata = maps.Clone(service.Metadata)
			services = append(services, service)
		}
	}
	slices.SortFunc(services, func(a, b Service) int {
		return cmp.Compare(a.ID, b.ID)
	})
	return services, d.connected
}
