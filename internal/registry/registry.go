// Package registry stores cluster ownership, identities and generations in one
// S3 document that is only ever changed by conditional writes.
package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

const schemaVersion = 1

var (
	ErrNotFound = errors.New("object not found")
	ErrConflict = errors.New("conditional write conflicted")
	// ErrNotOwner means another installation owns the cluster.
	ErrNotOwner = errors.New("registry is owned by another installation")
)

// Objects is the part of S3 the operator needs. All keys are relative to the cluster prefix.
type Objects interface {
	Get(ctx context.Context, key string) (body []byte, etag string, err error)
	// Put writes only if the stored ETag matches, or only if absent when ifMatch is empty.
	Put(ctx context.Context, key string, body []byte, ifMatch string) error
	// List returns all keys below prefix, or at most max when max > 0.
	List(ctx context.Context, prefix string, max int32) ([]string, error)
	// Delete succeeds also if there is no such object.
	Delete(ctx context.Context, key string) error
}

type DatabaseState string

const (
	// Reserved: identities are allocated, the timeline may not exist yet.
	Reserved DatabaseState = "Reserved"
	// Created: the timeline existed. It must never be created again.
	Created DatabaseState = "Created"
	// Deleting: the data is being removed for good.
	Deleting DatabaseState = "Deleting"
)

// Source is where a branch starts.
type Source struct {
	DatabaseID string `json:"databaseID"`
	// Time is empty for a branch of the latest state.
	Time string `json:"time,omitempty"`
	// TimelineID and LSN are the exact position. They are recorded before the branch is created.
	TimelineID string `json:"timelineID,omitempty"`
	LSN        string `json:"lsn,omitempty"`
}

type Database struct {
	// Name is the NeonDatabase bound to this identity. Empty once that resource was deleted.
	Name       string `json:"name,omitempty"`
	TenantID   string `json:"tenantID"`
	TimelineID string `json:"timelineID"`
	// Ancestors are the earlier timelines of this database that recoveries continued, oldest first.
	Ancestors       []string      `json:"ancestors,omitempty"`
	PostgresVersion int           `json:"postgresVersion"`
	State           DatabaseState `json:"state"`
	// Source is set for branches.
	Source *Source `json:"source,omitempty"`
	// PostgresName is the name inside PostgreSQL if it is not the databaseID. Branches keep the name of their source.
	PostgresName string `json:"postgresName,omitempty"`
	// Owner is the PostgreSQL role that all tables belong to.
	Owner string `json:"owner,omitempty"`
	// Importing means that a dump still has to be imported.
	Importing bool `json:"importing,omitempty"`
}

// Timelines returns every timeline that belongs to the database alone, newest first.
func (d Database) Timelines() []string {
	out := slices.Clone(d.Ancestors)
	out = append(out, d.TimelineID)
	slices.Reverse(out)
	return out
}

// Dependents returns the databases that start on a timeline of the given one, or are about to.
func (s *State) Dependents(databaseID string) []string {
	own := s.Databases[databaseID].Timelines()
	var out []string
	for id, db := range s.Databases {
		if src := db.Source; id != databaseID && src != nil && (slices.Contains(own, src.TimelineID) || src.TimelineID == "" && src.DatabaseID == databaseID) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// Operation is a takeover in progress.
type Operation struct {
	RequestID string `json:"requestID"`
	FromEpoch int64  `json:"fromEpoch"`
	// Branches maps databaseID to the reserved timeline that continues the database.
	Branches map[string]string `json:"branches"`
}

type State struct {
	SchemaVersion     int                 `json:"schemaVersion"`
	Revision          int64               `json:"revision"`
	ClusterID         string              `json:"clusterID"`
	OwnerID           string              `json:"ownerID"`
	Epoch             int64               `json:"epoch"`
	Databases         map[string]Database `json:"databases"`
	TenantGenerations map[string]uint32   `json:"tenantGenerations"`
	// Claims maps component to the UID of its PVC in the current epoch.
	Claims            map[string]string `json:"claims"`
	ActiveOperation   *Operation        `json:"activeOperation,omitempty"`
	CompletedRequests []string          `json:"completedRequests"`
}

func NewState(clusterID, ownerID, requestID string) *State {
	return &State{SchemaVersion: schemaVersion, Revision: 1, ClusterID: clusterID, OwnerID: ownerID, Epoch: 1,
		Databases: map[string]Database{}, TenantGenerations: map[string]uint32{}, Claims: map[string]string{},
		CompletedRequests: []string{requestID}}
}

func (s *State) Completed(requestID string) bool {
	return slices.Contains(s.CompletedRequests, requestID)
}

// NextGeneration reserves a generation above every earlier one for the tenant.
func (s *State) NextGeneration(tenantID string) uint32 {
	s.TenantGenerations[tenantID]++
	return s.TenantGenerations[tenantID]
}

type Store struct {
	Objects   Objects
	ClusterID string
}

const stateKey = "control/v1/state.json"

// Load returns ErrNotFound only if the backend positively reports a missing document.
func (s *Store) Load(ctx context.Context) (*State, string, error) {
	body, etag, err := s.Objects.Get(ctx, stateKey)
	if err != nil {
		return nil, "", fmt.Errorf("read registry: %w", err)
	}
	st := &State{}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(st); err != nil {
		return nil, "", fmt.Errorf("registry is unreadable: %w", err)
	}
	if st.SchemaVersion != schemaVersion || etag == "" {
		return nil, "", fmt.Errorf("unsupported registry schema %d", st.SchemaVersion)
	}
	if st.ClusterID != s.ClusterID {
		return nil, "", fmt.Errorf("registry belongs to cluster %q", st.ClusterID)
	}
	if st.Databases == nil {
		st.Databases = map[string]Database{}
	}
	if st.TenantGenerations == nil {
		st.TenantGenerations = map[string]uint32{}
	}
	if st.Claims == nil {
		st.Claims = map[string]string{}
	}
	return st, etag, nil
}

// Empty reports whether nothing at all exists below the cluster prefix.
func (s *Store) Empty(ctx context.Context) (bool, error) {
	keys, err := s.Objects.List(ctx, "", 1)
	return err == nil && len(keys) == 0, err
}

// Create writes the first document. It fails if one exists.
func (s *Store) Create(ctx context.Context, st *State) error { return s.write(ctx, st, "") }

func (s *Store) write(ctx context.Context, st *State, etag string) error {
	body, err := json.Marshal(st)
	if err != nil {
		return err
	}
	err = s.Objects.Put(ctx, stateKey, body, etag)
	if err == nil || errors.Is(err, ErrConflict) && etag == "" {
		return err
	}
	// The write may have succeeded although the response was lost, also when a
	// client retry then reported a conflict. Only an identical readback confirms it.
	stored, _, readErr := s.Objects.Get(ctx, stateKey)
	if readErr == nil && bytes.Equal(stored, body) {
		return nil
	}
	return err
}

// Update applies change to the latest document on behalf of ownerID and retries conflicts.
// change must be safe to call repeatedly.
func (s *Store) Update(ctx context.Context, ownerID string, change func(*State) error) (*State, error) {
	return s.update(ctx, func(st *State) error {
		if st.OwnerID != ownerID {
			return ErrNotOwner
		}
		return change(st)
	})
}

func (s *Store) update(ctx context.Context, change func(*State) error) (*State, error) {
	for range 10 {
		st, etag, err := s.Load(ctx)
		if err != nil {
			return nil, err
		}
		before, _ := json.Marshal(st)
		if err := change(st); err != nil {
			return nil, err
		}
		if after, _ := json.Marshal(st); bytes.Equal(before, after) {
			return st, nil
		}
		st.Revision++
		if err = s.write(ctx, st, etag); err == nil {
			return st, nil
		}
		if !errors.Is(err, ErrConflict) {
			return nil, fmt.Errorf("write registry: %w", err)
		}
	}
	return nil, ErrConflict
}

// TakeOver transfers ownership to ownerID if the document is still at expectedEpoch.
func (s *Store) TakeOver(ctx context.Context, ownerID, requestID string, expectedEpoch int64) (*State, error) {
	return s.update(ctx, func(st *State) error {
		if st.OwnerID == ownerID && st.ActiveOperation != nil && st.ActiveOperation.RequestID == requestID {
			return nil
		}
		if st.Epoch != expectedEpoch {
			return fmt.Errorf("registry is at epoch %d, the request expects %d", st.Epoch, expectedEpoch)
		}
		if st.Completed(requestID) {
			return fmt.Errorf("request %q was already completed", requestID)
		}
		st.OwnerID, st.Epoch, st.Claims = ownerID, st.Epoch+1, map[string]string{}
		st.ActiveOperation = &Operation{RequestID: requestID, FromEpoch: expectedEpoch, Branches: map[string]string{}}
		return nil
	})
}
