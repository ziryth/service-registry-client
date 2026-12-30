// Package registry registers and discovers applications on a service registry.
package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	requestTimeout   = 5 * time.Second
	maxResponseBytes = 32 << 20 // A list or snapshot can span many registrations.
)

// Client is safe for concurrent use. Configure OnError before using the client.
type Client struct {
	address string
	http    *http.Client

	// OnError is called synchronously before Maintain or Discovery.Run retries.
	// It should return promptly and may be called by several loops concurrently.
	// Terminal errors are returned to the caller instead.
	OnError func(error)
}

// NewClient accepts an HTTP or HTTPS origin. It does not contact the registry.
func NewClient(address string) (*Client, error) {
	u, err := url.Parse(address)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || strings.ContainsAny(address, "?#") || (u.Path != "" && u.EscapedPath() != "/") {
		return nil, errors.New("registry address must be an HTTP or HTTPS origin")
	}
	if strings.HasPrefix(u.Host, "[") {
		ip, err := netip.ParseAddr(u.Hostname())
		if err != nil || !ip.Is6() || ip.Zone() != "" {
			return nil, errors.New("invalid registry IPv6 address")
		}
	} else if strings.ContainsAny(u.Hostname(), ":[]") {
		return nil, errors.New("invalid registry host")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return nil, errors.New("invalid registry port")
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return nil, errors.New("missing registry port")
	}

	return &Client{
		address: u.Scheme + "://" + u.Host,
		http: &http.Client{
			// A redirect must not turn a registration into a GET or send it
			// to a different registry. SSE has no overall request timeout.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Problem describes an unsuccessful registry response. Use Status, not Detail,
// to distinguish errors. Status is always taken from the HTTP response.
type Problem struct {
	Type   string `json:"type"`
	Title  string `json:"title"`
	Status int    `json:"status"`
	Detail string `json:"detail"`
}

func (p *Problem) Error() string {
	message := fmt.Sprintf("registry: %d %s", p.Status, p.Title)
	if p.Detail != "" {
		message += ": " + p.Detail
	}
	return message
}

func readProblem(res *http.Response) *Problem {
	var p Problem
	// A proxy may return HTML or an empty body instead of problem details.
	data, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	if err != nil || json.Unmarshal(data, &p) != nil {
		p = Problem{}
	}
	p.Status = res.StatusCode
	if p.Title == "" {
		p.Title = http.StatusText(p.Status)
	}
	return &p
}

// request is for finite operations only. The deadline covers the body as well
// as establishing the connection and waiting for response headers.
func (c *Client) request(ctx context.Context, method, path string, body []byte, result any) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, method, c.address+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	switch method {
	case http.MethodPut:
		if res.StatusCode == http.StatusCreated || res.StatusCode == http.StatusNoContent {
			return nil
		}
	case http.MethodDelete:
		if res.StatusCode == http.StatusNoContent {
			return nil
		}
	case http.MethodGet:
		if res.StatusCode == http.StatusOK {
			return readJSON(res.Body, result)
		}
	}
	return readProblem(res)
}

func readJSON(body io.Reader, result any) error {
	data, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxResponseBytes {
		return errors.New("registry response exceeds 32 MiB")
	}
	if !utf8.Valid(data) {
		return errors.New("registry response is not UTF-8")
	}
	return json.Unmarshal(data, result)
}
