// Package neon talks to one pinned Neon build: its management API, its
// configuration files and its remote layout.
package neon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

var ErrNotFound = errors.New("not found on the pageserver")

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func NewClient(baseURL string) *Client {
	return &Client{BaseURL: baseURL, HTTP: &http.Client{Timeout: 60 * time.Second}}
}

type Tenant struct {
	ID         string `json:"id"`
	Generation uint32 `json:"generation"`
	State      struct {
		Slug string `json:"slug"`
	} `json:"state"`
}

type Timeline struct {
	TenantID   string `json:"tenant_id"`
	TimelineID string `json:"timeline_id"`
	// State is a string or, for broken timelines, an object.
	State json.RawMessage `json:"state"`
	// The confirmed position. The plain remote_consistent_lsn is unconfirmed, and 0/0 after a restart until the next upload.
	RemoteConsistentLSN string `json:"remote_consistent_lsn_visible"`
}

func (t *Timeline) Active() bool { return string(t.State) == `"Active"` }

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode == http.StatusNotFound {
		return ErrNotFound
	}
	if res.StatusCode/100 != 2 {
		return fmt.Errorf("pageserver %s %s: %d %.300s", method, path, res.StatusCode, strings.TrimSpace(string(data)))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}

// Status succeeds once the pageserver has finished re-attach and serves its API.
func (c *Client) Status(ctx context.Context) error {
	return c.do(ctx, http.MethodGet, "/v1/status", nil, nil)
}

func (c *Client) Tenant(ctx context.Context, id string) (*Tenant, error) {
	t := &Tenant{}
	if err := c.do(ctx, http.MethodGet, "/v1/tenant/"+id, nil, t); err != nil {
		return nil, err
	}
	if t.ID != id {
		return nil, fmt.Errorf("pageserver returned tenant %q for %q", t.ID, id)
	}
	return t, nil
}

func (c *Client) Attach(ctx context.Context, id string, generation uint32, conf TenantConfig) error {
	return c.do(ctx, http.MethodPut, "/v1/tenant/"+id+"/location_config",
		map[string]any{"mode": "AttachedSingle", "generation": generation, "tenant_conf": conf}, nil)
}

// Branch creates a timeline that continues ancestor at its last record. Repeating it with the same ID is safe.
func (c *Client) Branch(ctx context.Context, tenant, timeline, ancestor string) error {
	return c.do(ctx, http.MethodPost, "/v1/tenant/"+tenant+"/timeline/",
		map[string]any{"new_timeline_id": timeline, "ancestor_timeline_id": ancestor}, nil)
}

// EnsureConfig updates the configuration of an attached tenant, for example after the cache volume grew.
func (c *Client) EnsureConfig(ctx context.Context, id string, want TenantConfig) error {
	var live struct {
		Overrides TenantConfig `json:"tenant_specific_overrides"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/tenant/"+id+"/config", nil, &live); err != nil {
		return err
	}
	// Neon reformats durations. They are constants, so comparing the numbers is enough.
	live.Overrides.PITRInterval, live.Overrides.CheckpointTimeout = want.PITRInterval, want.CheckpointTimeout
	if live.Overrides == want {
		return nil
	}
	return c.do(ctx, http.MethodPut, "/v1/tenant/config", struct {
		TenantID string `json:"tenant_id"`
		TenantConfig
	}{id, want}, nil)
}

func (c *Client) Timeline(ctx context.Context, tenant, timeline string) (*Timeline, error) {
	t := &Timeline{}
	if err := c.do(ctx, http.MethodGet, "/v1/tenant/"+tenant+"/timeline/"+timeline, nil, t); err != nil {
		return nil, err
	}
	if t.TenantID != tenant || t.TimelineID != timeline {
		return nil, fmt.Errorf("pageserver returned timeline %s/%s for %s/%s", t.TenantID, t.TimelineID, tenant, timeline)
	}
	return t, nil
}

// CreateTimeline creates a root timeline. Repeating it with the same ID is safe.
func (c *Client) CreateTimeline(ctx context.Context, tenant, timeline string, pgVersion int) error {
	return c.do(ctx, http.MethodPost, "/v1/tenant/"+tenant+"/timeline/",
		map[string]any{"new_timeline_id": timeline, "pg_version": pgVersion}, nil)
}
