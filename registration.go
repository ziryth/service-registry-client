package registry

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"time"
)

const (
	heartbeatInterval = 10 * time.Second
	maxRetryDelay     = 10 * time.Second
)

// Maintain registers immediately and renews the same registration every ten
// seconds. It retries temporary failures until cancellation or a permanent error.
// Cancellation returns ctx.Err() without deregistering. Stop Maintain before
// changing the registration.
func (c *Client) Maintain(ctx context.Context, service Service) error {
	return c.maintain(ctx, service, heartbeatInterval)
}

func (c *Client) maintain(ctx context.Context, service Service, interval time.Duration) error {
	body, err := encodeRegistration(service)
	if err != nil {
		return err
	}

	// The encoded body is our immutable copy, including all metadata.
	var delay time.Duration
	for {
		// Measure from the start of the PUT so a slow acknowledgment
		// doesn't postpone the next heartbeat.
		start := time.Now()
		err := c.request(ctx, http.MethodPut, "/services/"+service.ID, body, nil)
		if err != nil {
			if err := c.retry(ctx, err, &delay); err != nil {
				return err
			}
			continue
		}
		delay = 0
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval - time.Since(start)):
		}
	}
}

func retryable(err error) bool {
	var problem *Problem
	if errors.As(err, &problem) {
		return problem.Status >= 500 && problem.Status < 600
	}
	var certificate *tls.CertificateVerificationError
	if errors.As(err, &certificate) {
		return false
	}
	var network net.Error
	return errors.As(err, &network) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// Only the managed loops retry. Each loop owns its delay and resets it after a
// successful registration or a complete snapshot, not merely a TCP connection.
func (c *Client) retry(ctx context.Context, err error, delay *time.Duration) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !retryable(err) {
		return err
	}
	if c.OnError != nil {
		c.OnError(err)
	}
	if *delay == 0 {
		*delay = time.Second
	} else {
		*delay = min(*delay*2, maxRetryDelay)
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(*delay):
		return nil
	}
}
