package registry

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"unicode/utf8"
)

// Service describes one application instance. ID is unique across all types.
type Service struct {
	ID       string            `json:"id"`
	Type     string            `json:"type"`
	Address  string            `json:"address"`
	OpenAPI  string            `json:"openapi"`
	Metadata map[string]string `json:"metadata"`
}

var identifierPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

var errInvalidID = errors.New("invalid instance ID")

// A missing field must not turn a partial response into a discovery update.
func (s Service) complete() bool {
	return identifierPattern.MatchString(s.ID) && s.Type != "" && s.Address != "" &&
		s.OpenAPI != "" && s.Metadata != nil
}

func checkServices(services []Service) error {
	if services == nil {
		return errors.New("expected a service array")
	}
	for _, service := range services {
		if !service.complete() {
			return errors.New("incomplete service in registry response")
		}
	}
	return nil
}

func encodeRegistration(s Service) ([]byte, error) {
	if !identifierPattern.MatchString(s.ID) {
		return nil, errInvalidID
	}
	// encoding/json silently replaces invalid UTF-8, potentially changing a
	// registration or collapsing two metadata keys into one.
	if !utf8.ValidString(s.Type) || !utf8.ValidString(s.Address) || !utf8.ValidString(s.OpenAPI) {
		return nil, errors.New("registration must be UTF-8")
	}
	for key, value := range s.Metadata {
		if !utf8.ValidString(key) || !utf8.ValidString(value) {
			return nil, errors.New("metadata must be UTF-8")
		}
	}

	// The ID belongs only in the path. An omitted map clears old metadata;
	// the registry rejects an explicit JSON null.
	return json.Marshal(struct {
		Type     string            `json:"type"`
		Address  string            `json:"address"`
		OpenAPI  string            `json:"openapi"`
		Metadata map[string]string `json:"metadata,omitempty"`
	}{s.Type, s.Address, s.OpenAPI, s.Metadata})
}

// Register creates, replaces or renews a complete registration once.
func (c *Client) Register(ctx context.Context, service Service) error {
	body, err := encodeRegistration(service)
	if err != nil {
		return err
	}
	return c.request(ctx, http.MethodPut, "/services/"+service.ID, body, nil)
}

// Deregister removes an instance. Removing an absent instance also succeeds.
func (c *Client) Deregister(ctx context.Context, id string) error {
	if !identifierPattern.MatchString(id) {
		return errInvalidID
	}
	return c.request(ctx, http.MethodDelete, "/services/"+id, nil, nil)
}

// Lookup retrieves an active instance. An absent instance returns found=false
// and no error.
func (c *Client) Lookup(ctx context.Context, id string) (service Service, found bool, err error) {
	if !identifierPattern.MatchString(id) {
		return Service{}, false, errInvalidID
	}
	err = c.request(ctx, http.MethodGet, "/services/"+id, nil, &service)
	if err != nil {
		var p *Problem
		if errors.As(err, &p) && p.Status == http.StatusNotFound {
			return Service{}, false, nil
		}
		return Service{}, false, err
	}
	if !service.complete() || service.ID != id {
		return Service{}, false, errors.New("invalid service in lookup response")
	}
	return service, true, nil
}

// List retrieves active instances sorted by ID. An empty type matches all types.
func (c *Client) List(ctx context.Context, serviceType string) ([]Service, error) {
	path := "/services"
	if serviceType != "" {
		path += "?type=" + url.QueryEscape(serviceType)
	}
	var services []Service
	if err := c.request(ctx, http.MethodGet, path, nil, &services); err != nil {
		return nil, err
	}
	if err := checkServices(services); err != nil {
		return nil, err
	}
	return services, nil
}
