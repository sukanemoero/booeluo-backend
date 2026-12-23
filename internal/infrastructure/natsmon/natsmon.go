// Package natsmon reads JetStream stream and consumer state from a NATS
// server's HTTP monitoring endpoint (GET /jsz) for the api's admin
// messaging view. The monitoring port is unauthenticated, so it must be a
// loopback or private address (validated by the configuration); the
// client never follows redirects, ignores proxy variables and bounds time
// and response size. Only names and counters are returned.
package natsmon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/modules/api"
)

// Limits of one read.
const (
	MaxResponseBytes = 2 << 20
	MaxStreams       = 64
	MaxConsumers     = 64
)

// Monitor reads one backend's monitoring endpoint.
type Monitor struct {
	base   *url.URL
	client *http.Client
}

var _ api.BrokerMonitor = (*Monitor)(nil)

// New returns a monitor for base (http://host:port of the monitoring
// listener).
func New(base string) (*Monitor, error) {
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, errors.New("natsmon: invalid monitoring URL")
	}
	d := &net.Dialer{Timeout: 2 * time.Second}
	t := &http.Transport{Proxy: nil, DialContext: d.DialContext, MaxIdleConns: 2, IdleConnTimeout: 30 * time.Second,
		ResponseHeaderTimeout: 3 * time.Second, DisableCompression: true}
	return &Monitor{base: u, client: &http.Client{Transport: t, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

type jsz struct {
	Accounts []struct {
		Streams []struct {
			Name  string `json:"name"`
			State struct {
				Messages uint64 `json:"messages"`
				Bytes    uint64 `json:"bytes"`
			} `json:"state"`
			Consumers []struct {
				Name           string `json:"name"`
				NumPending     uint64 `json:"num_pending"`
				NumAckPending  int    `json:"num_ack_pending"`
				NumRedelivered int    `json:"num_redelivered"`
				NumWaiting     int    `json:"num_waiting"`
			} `json:"consumer_detail"`
		} `json:"stream_detail"`
	} `json:"account_details"`
}

// Streams implements api.BrokerMonitor.
func (m *Monitor) Streams(ctx context.Context) ([]api.BrokerStream, bool, error) {
	u := *m.base
	u.Path = "/jsz"
	u.RawQuery = "accounts=true&streams=true&consumers=true&config=false"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, false, err
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, false, errors.New("natsmon: monitoring endpoint unreachable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("natsmon: monitoring endpoint answered %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil {
		return nil, false, errors.New("natsmon: read failed")
	}
	if len(raw) > MaxResponseBytes {
		return nil, false, errors.New("natsmon: response too large")
	}
	var doc jsz
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, false, errors.New("natsmon: malformed response")
	}
	out := []api.BrokerStream{}
	truncated := false
	for _, a := range doc.Accounts {
		for _, s := range a.Streams {
			if len(out) >= MaxStreams {
				truncated = true
				break
			}
			bs := api.BrokerStream{Name: s.Name, Messages: s.State.Messages, Bytes: s.State.Bytes, Consumers: []api.BrokerConsumer{}}
			for i, c := range s.Consumers {
				if i >= MaxConsumers {
					truncated = true
					break
				}
				bs.Consumers = append(bs.Consumers, api.BrokerConsumer{Name: c.Name, NumPending: c.NumPending,
					NumAckPending: c.NumAckPending, NumRedelivered: c.NumRedelivered, NumWaiting: c.NumWaiting})
			}
			out = append(out, bs)
		}
	}
	return out, truncated, nil
}
