// Package client talks to the cluster. It finds the leader by itself and
// repeats a request until it is answered; the servers apply a repeated write
// only once.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/KNCn23/raft-kv/internal/server"
)

// ErrNoAnswer means that the context ended first. A write may have been
// applied, or may still be.
var ErrNoAnswer = errors.New("the cluster did not answer in time")

const (
	attemptTimeout = 2 * time.Second
	pause          = 50 * time.Millisecond
)

// Client sends one request at a time. Use several clients for concurrency.
type Client struct {
	mu      sync.Mutex
	nodes   []string
	target  int // the node to ask
	silent  int // the node that has just not answered, or -1
	id, seq uint64
	http    *http.Client
}

func New(nodes []string) *Client {
	return &Client{
		nodes:  nodes,
		silent: -1,
		id:     rand.Uint64() | 1,
		http: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
}

func (c *Client) Get(ctx context.Context, key string) (value string, ok bool, err error) {
	return c.do(ctx, http.MethodGet, key, "")
}

// Put returns whether it replaced an older value.
func (c *Client) Put(ctx context.Context, key, value string) (existed bool, err error) {
	_, existed, err = c.do(ctx, http.MethodPut, key, value)
	return existed, err
}

// Delete returns whether there was something to delete.
func (c *Client) Delete(ctx context.Context, key string) (existed bool, err error) {
	_, existed, err = c.do(ctx, http.MethodDelete, key, "")
	return existed, err
}

// Status asks one node about itself.
func (c *Client) Status(ctx context.Context, node string) (s server.Status, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+node+"/status", nil)
	if err != nil {
		return s, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return s, errors.New(resp.Status)
	}
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

func (c *Client) do(ctx context.Context, method, key, value string) (string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if method != http.MethodGet {
		c.seq++
	}
	for {
		answer, existed, final, err := c.attempt(ctx, method, key, value)
		if final {
			return answer, existed, err
		}
		select {
		case <-ctx.Done():
			return "", false, fmt.Errorf("%w (last problem: %v)", ErrNoAnswer, err)
		case <-time.After(pause):
		}
	}
}

// attempt asks one node. Unless the answer is final, it picks the node to ask
// next.
func (c *Client) attempt(ctx context.Context, method, key, value string) (answer string, existed, final bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	next := (c.target + 1) % len(c.nodes)
	defer func() {
		if !final {
			c.target = next
		}
	}()
	req, err := http.NewRequestWithContext(ctx, method,
		"http://"+c.nodes[c.target]+"/kv?key="+url.QueryEscape(key), strings.NewReader(value))
	if err != nil {
		return "", false, true, err
	}
	if method != http.MethodGet {
		req.Header.Set(server.HeaderClient, strconv.FormatUint(c.id, 10))
		req.Header.Set(server.HeaderSeq, strconv.FormatUint(c.seq, 10))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		c.silent = c.target
		return "", false, false, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		c.silent = c.target
		return "", false, false, err
	}
	// A node that is cut off together with an old leader keeps sending us
	// there. Ignore that once, so that every node gets its turn.
	silent := c.silent
	c.silent = -1
	if resp.StatusCode == http.StatusGatewayTimeout {
		c.silent = c.target
	}
	if result := resp.Header.Get(server.HeaderExisted); result != "" {
		if result != "true" {
			body = nil
		}
		return string(body), result == "true", true, nil
	}
	err = fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(body)))
	if resp.StatusCode == http.StatusTemporaryRedirect {
		err = errors.New("no leader")
		if i := slices.Index(c.nodes, resp.Header.Get(server.HeaderLeader)); i >= 0 && i != silent {
			next = i
		}
	}
	return "", false, resp.StatusCode/100 == 4, err
}
