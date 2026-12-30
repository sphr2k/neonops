// Package neon talks to one pinned Neon build: its management APIs, its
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
	"net/url"
	"strconv"
	"strings"
	"time"
)

var (
	ErrNotFound = errors.New("not found")
	// ErrNoHistory means that the requested time is older than the retained history.
	ErrNoHistory = errors.New("the requested time is older than the retained history")
)

type client struct {
	baseURL, token string
	http           *http.Client
}

func newClient(baseURL, token string) client {
	return client{baseURL: baseURL, token: token, http: &http.Client{Timeout: 60 * time.Second}}
}

type Pageserver struct{ client }

func NewPageserver(baseURL, token string) *Pageserver { return &Pageserver{newClient(baseURL, token)} }

type Safekeeper struct{ client }

func NewSafekeeper(baseURL, token string) *Safekeeper { return &Safekeeper{newClient(baseURL, token)} }

// LSN is a position in the WAL.
type LSN uint64

func (l LSN) String() string { return fmt.Sprintf("%X/%X", uint32(l>>32), uint32(l)) }

func (l LSN) MarshalText() ([]byte, error) { return []byte(l.String()), nil }

func (l *LSN) UnmarshalText(b []byte) error {
	high, low, ok := strings.Cut(string(b), "/")
	h, err1 := strconv.ParseUint(high, 16, 32)
	lo, err2 := strconv.ParseUint(low, 16, 32)
	if !ok || err1 != nil || err2 != nil {
		return fmt.Errorf("invalid LSN %q", b)
	}
	*l = LSN(h<<32 | lo)
	return nil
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
	RemoteConsistentLSN LSN `json:"remote_consistent_lsn_visible"`
	// LastRecordLSN is how far the pageserver has processed the WAL.
	LastRecordLSN LSN `json:"last_record_lsn"`
	// The branch point, unset for a root timeline.
	AncestorTimelineID string `json:"ancestor_timeline_id"`
	AncestorLSN        *LSN   `json:"ancestor_lsn"`
}

func (t *Timeline) Active() bool { return string(t.State) == `"Active"` }

func (c client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.token)
	res, err := c.http.Do(req)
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
		return fmt.Errorf("%s %s: %d %.300s", method, path, res.StatusCode, strings.TrimSpace(string(data)))
	}
	switch out := out.(type) {
	case nil:
		return nil
	case *[]byte:
		*out = data
		return nil
	}
	return json.Unmarshal(data, out)
}

func (c *Pageserver) Tenant(ctx context.Context, id string) (*Tenant, error) {
	t := &Tenant{}
	if err := c.do(ctx, http.MethodGet, "/v1/tenant/"+id, nil, t); err != nil {
		return nil, err
	}
	if t.ID != id {
		return nil, fmt.Errorf("pageserver returned tenant %q for %q", t.ID, id)
	}
	return t, nil
}

func (c *Pageserver) Attach(ctx context.Context, id string, generation uint32, conf TenantConfig) error {
	return c.do(ctx, http.MethodPut, "/v1/tenant/"+id+"/location_config",
		map[string]any{"mode": "AttachedSingle", "generation": generation, "tenant_conf": conf}, nil)
}

// Branch creates a timeline that continues ancestor at a position, or at its last record if at is nil.
// Repeating it with the same arguments is safe.
func (c *Pageserver) Branch(ctx context.Context, tenant, timeline, ancestor string, at *LSN) error {
	in := map[string]any{"new_timeline_id": timeline, "ancestor_timeline_id": ancestor}
	if at != nil {
		in["ancestor_start_lsn"] = at
	}
	return c.do(ctx, http.MethodPost, "/v1/tenant/"+tenant+"/timeline/", in, nil)
}

// Point is a position on a timeline.
type Point struct {
	Timeline string
	LSN      LSN
	// Latest means that the pageserver knows no commit after the requested time.
	Latest bool
}

// PointAt finds the state of a timeline at a time. It follows branch points and recoveries into the past.
func (c *Pageserver) PointAt(ctx context.Context, tenant, timeline string, at time.Time) (*Point, error) {
	tl, err := c.Timeline(ctx, tenant, timeline)
	if err != nil {
		return nil, err
	}
	var found struct {
		LSN  LSN    `json:"lsn"`
		Kind string `json:"kind"`
	}
	// The lease keeps garbage collection away until the branch exists.
	query := url.Values{"timestamp": {at.UTC().Format(time.RFC3339Nano)}, "with_lease": {"true"}}
	if err := c.do(ctx, http.MethodGet, "/v1/tenant/"+tenant+"/timeline/"+timeline+"/get_lsn_by_timestamp?"+query.Encode(), nil, &found); err != nil {
		return nil, err
	}
	switch found.Kind {
	case "present", "future":
		return &Point{timeline, found.LSN, found.Kind == "future"}, nil
	case "past", "nodata":
	default:
		return nil, fmt.Errorf("unknown kind of position %q", found.Kind)
	}
	// Every commit of this timeline is newer. LSN is now the start of its history: the
	// branch point, or a later position if garbage collection has removed older history.
	if tl.AncestorTimelineID == "" || tl.AncestorLSN == nil || found.LSN > *tl.AncestorLSN {
		return nil, ErrNoHistory
	}
	p, err := c.PointAt(ctx, tenant, tl.AncestorTimelineID, at)
	if err != nil {
		return nil, err
	}
	if p.LSN < *tl.AncestorLSN {
		p.Latest = false
		return p, nil
	}
	// The time lies between the branch point and the first commit after it.
	return &Point{Timeline: timeline, LSN: *tl.AncestorLSN}, nil
}

// DeleteTimeline starts the deletion of a timeline and its remote objects. It is done once this returns ErrNotFound.
func (c *Pageserver) DeleteTimeline(ctx context.Context, tenant, timeline string) error {
	return c.do(ctx, http.MethodDelete, "/v1/tenant/"+tenant+"/timeline/"+timeline, nil, nil)
}

// DeleteTenant removes a tenant and its remote objects. Repeating it is safe.
func (c *Pageserver) DeleteTenant(ctx context.Context, tenant string) error {
	return c.do(ctx, http.MethodDelete, "/v1/tenant/"+tenant, nil, nil)
}

type WAL struct {
	// CommitLSN is what the safekeeper streams to the pageserver.
	CommitLSN LSN `json:"commit_lsn"`
	// FlushLSN covers every acknowledged commit.
	FlushLSN LSN `json:"flush_lsn"`
	// BackupLSN is how far full segments are in object storage.
	BackupLSN LSN `json:"backup_lsn"`
	// RemoteConsistentLSN is what the pageserver has confirmed to the safekeeper.
	RemoteConsistentLSN LSN `json:"remote_consistent_lsn"`
}

func (c *Safekeeper) Timeline(ctx context.Context, tenant, timeline string) (*WAL, error) {
	w := &WAL{}
	if err := c.do(ctx, http.MethodGet, "/v1/tenant/"+tenant+"/timeline/"+timeline, nil, w); err != nil {
		return nil, err
	}
	return w, nil
}

// CorruptionDetected says whether the pageserver reported damaged data in a timeline.
// Neon tells this only in a metric, and forgets it when the safekeeper restarts.
func (c *Safekeeper) CorruptionDetected(ctx context.Context, tenant, timeline string) (bool, error) {
	var metrics []byte
	if err := c.do(ctx, http.MethodGet, "/metrics", nil, &metrics); err != nil {
		return false, err
	}
	series := fmt.Sprintf("safekeeper_ps_corruption_detected{tenant_id=%q,timeline_id=%q} ", tenant, timeline)
	for line := range strings.Lines(string(metrics)) {
		if value, ok := strings.CutPrefix(line, series); ok {
			return strings.TrimSpace(value) != "0", nil
		}
	}
	return false, ErrNotFound
}

// DeleteTimeline removes the local and archived WAL of a timeline. Repeating it is safe.
func (c *Safekeeper) DeleteTimeline(ctx context.Context, tenant, timeline string) error {
	return c.do(ctx, http.MethodDelete, "/v1/tenant/"+tenant+"/timeline/"+timeline, nil, nil)
}

// EnsureConfig updates the configuration of an attached tenant, for example after the cache volume grew.
func (c *Pageserver) EnsureConfig(ctx context.Context, id string, want TenantConfig) error {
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

func (c *Pageserver) Timeline(ctx context.Context, tenant, timeline string) (*Timeline, error) {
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
func (c *Pageserver) CreateTimeline(ctx context.Context, tenant, timeline string, pgVersion int) error {
	return c.do(ctx, http.MethodPost, "/v1/tenant/"+tenant+"/timeline/",
		map[string]any{"new_timeline_id": timeline, "pg_version": pgVersion}, nil)
}
