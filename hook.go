package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Hook names, as in /api/v1/plugin-hooks/<hook>.
const (
	hookReleases   = "releases"
	hookDownloader = "downloader"
)

const (
	pollTimeout   = 40 * time.Second // HolyArrs holds a poll up to 25 seconds
	answerTimeout = 30 * time.Second
	answerMax     = 20 << 20 // the most HolyArrs reads of one answer
	backoffFirst  = time.Second
	backoffMost   = time.Minute
	pollGuard     = time.Second // least time between two empty polls
)

// job is one piece of work HolyArrs hands over.
type job struct {
	ID      string          `json:"id"`
	Op      string          `json:"op"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// handler does one job and returns the data to answer with.
type handler func(ctx context.Context, op string, payload json.RawMessage) (any, error)

var errRefused = errors.New("refused")

// hookLoop long-polls one hook and answers each job.
type hookLoop struct {
	target, token, hook, scope string
	client                     *http.Client
	handle                     handler
	slots                      chan struct{}
	log                        *log.Logger
	pause                      func(ctx context.Context, d time.Duration) bool
}

func newHookLoop(target, token, hook, scope string, parallel int, h handler, l *log.Logger) *hookLoop {
	return &hookLoop{
		target: strings.TrimRight(target, "/"), token: token, hook: hook, scope: scope,
		// HolyArrs is on loopback, which never goes through the proxy.
		client: &http.Client{Transport: &http.Transport{Proxy: nil}},
		handle: h, slots: make(chan struct{}, parallel), log: l, pause: sleep,
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (h *hookLoop) path() string { return h.target + "/api/v1/plugin-hooks/" + h.hook }

// run polls until ctx ends, waiting longer each time HolyArrs does not answer.
func (h *hookLoop) run(ctx context.Context) {
	var wait time.Duration
	for ctx.Err() == nil {
		began := time.Now()
		j, err := h.next(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			if errors.Is(err, errRefused) {
				wait = backoffMost
				h.log.Printf("%s: HolyArrs refused the plugin; approve %s on the Plugins page. Asking again in %s", h.hook, h.scope, wait)
			} else {
				wait = min(max(2*wait, backoffFirst), backoffMost)
				h.log.Printf("%s: HolyArrs did not answer (%v); asking again in %s", h.hook, err, wait)
			}
			if !h.pause(ctx, wait) {
				return
			}
			continue
		}
		wait = 0
		if j == nil {
			if time.Since(began) < pollGuard && !h.pause(ctx, pollGuard) {
				return
			}
			continue
		}
		select {
		case h.slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		go func(j job) {
			defer func() { <-h.slots }()
			data, err := h.handle(ctx, j.Op, j.Payload)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				// What HolyArrs is told goes in this log too, so a refused
				// grab or a failed check can be seen here.
				h.log.Printf("%s %s: %v", h.hook, trimTo(j.Op, 20), err)
				h.reply(ctx, j.ID, nil, err.Error())
				return
			}
			h.reply(ctx, j.ID, data, "")
		}(*j)
	}
}

func (h *hookLoop) next(ctx context.Context) (*job, error) {
	cctx, cancel := context.WithTimeout(ctx, pollTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodGet, h.path(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+h.token)
	resp, err := h.client.Do(req)
	if err != nil {
		return nil, plain(err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil, nil
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden:
		return nil, errRefused
	default:
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	var j job
	if err := json.NewDecoder(io.LimitReader(resp.Body, answerMax)).Decode(&j); err != nil || j.ID == "" {
		return nil, errors.New("a job could not be read")
	}
	return &j, nil
}

// reply posts {"job", "data"} or {"job", "error"}.
func (h *hookLoop) reply(ctx context.Context, id string, data any, why string) {
	body, err := encodeAnswer(id, data, why)
	if err == nil && body.Len() > answerMax-1024 {
		body, err = encodeAnswer(id, nil, "the answer is too large")
	}
	if err != nil {
		h.log.Printf("%s: an answer could not be written: %v", h.hook, err)
		return
	}
	cctx, cancel := context.WithTimeout(ctx, answerTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(cctx, http.MethodPost, h.path(), body)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+h.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			h.log.Printf("%s: the answer did not reach HolyArrs: %v", h.hook, plain(err))
		}
		return
	}
	resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone:
		h.log.Printf("%s: HolyArrs had stopped waiting for this answer", h.hook)
	case resp.StatusCode/100 != 2:
		h.log.Printf("%s: HolyArrs refused the answer: status %d", h.hook, resp.StatusCode)
	}
}

func encodeAnswer(id string, data any, why string) (*bytes.Buffer, error) {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	err := e.Encode(struct {
		Job   string `json:"job"`
		Data  any    `json:"data,omitempty"`
		Error string `json:"error,omitempty"`
	}{id, data, why})
	return &b, err
}

// plain is a connection error without the address, which may hold a key.
func plain(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return ue.Err
	}
	return err
}
