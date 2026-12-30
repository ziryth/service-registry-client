package registry

import (
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"
)

// EventType is the event name sent by the registry.
type EventType string

const (
	Snapshot       EventType = "SNAPSHOT"
	ServiceAdded   EventType = "SERVICE_ADDED"
	ServiceUpdated EventType = "SERVICE_UPDATED"
	ServiceRemoved EventType = "SERVICE_REMOVED"
	ServiceExpired EventType = "SERVICE_EXPIRED"
)

// Event contains Services for a snapshot and Service for a single change.
// The caller owns the decoded data, including all metadata maps.
type Event struct {
	Type     EventType
	Services []Service
	Service  Service
}

func decodeEvent(kind EventType, data []byte) (Event, error) {
	if !utf8.Valid(data) {
		return Event{}, errors.New("event data is not UTF-8")
	}
	event := Event{Type: kind}
	switch kind {
	case Snapshot:
		if err := json.Unmarshal(data, &event.Services); err != nil {
			return Event{}, err
		}
		if err := checkServices(event.Services); err != nil {
			return Event{}, err
		}
	case ServiceAdded, ServiceUpdated, ServiceRemoved, ServiceExpired:
		if err := json.Unmarshal(data, &event.Service); err != nil {
			return Event{}, err
		}
		if !event.Service.complete() {
			return Event{}, errors.New("incomplete service in registry event")
		}
	default:
		return Event{}, fmt.Errorf("unknown registry event %q", kind)
	}
	return event, nil
}
