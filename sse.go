package registry

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"
)

const streamIdleTimeout = 45 * time.Second

// Subscription reads one event stream. Use a single reader and always defer
// Close. Close or cancellation of the subscription context interrupts Next.
type Subscription struct {
	ctx          context.Context
	cancel       context.CancelCauseFunc
	body         io.ReadCloser
	lines        *bufio.Scanner
	idle         time.Duration
	haveSnapshot bool
}

// Subscribe opens a global stream. The first Next returns a complete snapshot.
// There is no replay: after a disconnect, subscribe again and replace all state.
func (c *Client) Subscribe(ctx context.Context) (*Subscription, error) {
	return c.subscribe(ctx, requestTimeout, streamIdleTimeout)
}

func (c *Client) subscribe(ctx context.Context, connect, idle time.Duration) (*Subscription, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	// A deadline on the request context would also end a healthy stream.
	timer := time.AfterFunc(connect, func() { cancel(context.DeadlineExceeded) })
	defer timer.Stop()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.address+"/events", nil)
	if err != nil {
		cancel(err)
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	res, err := c.http.Do(req)
	if err != nil {
		cancel(err)
		return nil, context.Cause(ctx)
	}
	if res.StatusCode != http.StatusOK {
		problem := readProblem(res)
		res.Body.Close()
		cancel(problem)
		return nil, problem
	}
	mediaType, params, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || mediaType != "text/event-stream" ||
		(params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")) {
		res.Body.Close()
		cancel(nil)
		return nil, errors.New("expected a UTF-8 registry event stream")
	}

	// The server sends an entire snapshot on one data line. Even a small
	// registry can exceed Scanner's default 64 KiB token limit.
	lines := bufio.NewScanner(res.Body)
	lines.Buffer(nil, maxResponseBytes+1)
	return &Subscription{ctx: ctx, cancel: cancel, body: res.Body, lines: lines, idle: idle}, nil
}

// Close releases the stream and stops any pending read.
func (s *Subscription) Close() error {
	s.cancel(context.Canceled)
	return s.body.Close()
}

// Next blocks until a complete event arrives. Comments are keepalives, not
// events. An error (including io.EOF) ends this subscription.
func (s *Subscription) Next() (Event, error) {
	if err := context.Cause(s.ctx); err != nil {
		return Event{}, err
	}
	timer := time.AfterFunc(s.idle, func() { s.cancel(context.DeadlineExceeded) })
	event, err := s.readEvent(timer)
	timer.Stop()
	if err != nil {
		s.cancel(err)
	}
	if err := context.Cause(s.ctx); err != nil {
		return Event{}, err
	}
	s.haveSnapshot = true
	return event, nil
}

func (s *Subscription) readEvent(timer *time.Timer) (Event, error) {
	var kind EventType
	var data []byte
	size := 0
	for s.lines.Scan() {
		if err := context.Cause(s.ctx); err != nil {
			return Event{}, err
		}
		timer.Reset(s.idle)
		line := s.lines.Bytes()
		if len(line) == 0 {
			if kind == "" && data == nil {
				size = 0
				continue
			}
			if !s.haveSnapshot && kind != Snapshot {
				return Event{}, errors.New("registry stream did not start with a snapshot")
			}
			if s.haveSnapshot && kind == Snapshot {
				return Event{}, errors.New("unexpected second snapshot")
			}
			return decodeEvent(kind, data)
		}

		size += len(line) + 1
		if size > maxResponseBytes {
			return Event{}, errors.New("registry event exceeds 32 MiB")
		}
		field, value, _ := bytes.Cut(line, []byte(":"))
		value = bytes.TrimPrefix(value, []byte(" "))
		switch string(field) {
		case "event":
			kind = EventType(value)
		case "data":
			if data != nil {
				data = append(data, '\n')
			}
			data = append(data, value...)
		}
	}
	if err := s.lines.Err(); err != nil {
		return Event{}, err
	}
	if kind != "" || data != nil {
		return Event{}, io.ErrUnexpectedEOF
	}
	return Event{}, io.EOF
}
