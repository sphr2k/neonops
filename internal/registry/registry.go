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

const schemaVersion = 2

var (
	ErrNotFound = errors.New("object not found")
	ErrConflict = errors.New("conditional write conflicted")
	// ErrNotOwner means another installation owns the cluster.
	ErrNotOwner = errors.New("registry is owned by another installation")
	// ErrSchema means that another version of NeonOps wrote the registry.
	ErrSchema = errors.New("the registry has a schema that this version of NeonOps does not support")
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

// Lifecycle is where an instance or a database is in its life.
type Lifecycle string

const (
	// Reserved: the names and identities are allocated, the timeline or database may not exist yet.
	Reserved Lifecycle = "Reserved"
	// Created: it existed. It must never be created again.
	Created Lifecycle = "Created"
	// Deleting: the data is being removed for good.
	Deleting Lifecycle = "Deleting"
	// Deleted is only for copies. The data is gone, but the time and the suffix still explain the past.
	Deleted Lifecycle = "Deleted"
)

// Source is where the timeline of a branch starts.
type Source struct {
	Instance string `json:"instance"`
	// Time is empty for a branch of the latest state.
	Time string `json:"time,omitempty"`
	// TimelineID and LSN are the exact position. They are recorded before the branch is created.
	TimelineID string `json:"timelineID,omitempty"`
	LSN        string `json:"lsn,omitempty"`
}

// Instance is one PostgreSQL server. Its data may outlive its NeonInstance.
type Instance struct {
	TenantID   string `json:"tenantID"`
	TimelineID string `json:"timelineID"`
	// Ancestors are the earlier timelines of this instance that recoveries continued, oldest first.
	Ancestors       []string  `json:"ancestors,omitempty"`
	PostgresVersion int       `json:"postgresVersion"`
	State           Lifecycle `json:"state"`
	// Manual means that the administrator owns the NeonInstance.
	Manual bool `json:"manual,omitempty"`
	// Shared marks the instance for the databases that ask for nothing but its version.
	Shared bool `json:"shared,omitempty"`
	// DatabaseID is the database that this instance was created for alone.
	DatabaseID string `json:"databaseID,omitempty"`
	// Source is set for branches. Of the databases they inherit they keep only the registered ones.
	Source *Source `json:"source,omitempty"`
}

// Database is one database inside an instance.
type Database struct {
	// Name is the NeonDatabase bound to this identity. Empty once that resource was deleted. The database is then closed.
	Name     string    `json:"name,omitempty"`
	Instance string    `json:"instance"`
	State    Lifecycle `json:"state"`
	// PostgresName is the name inside PostgreSQL. Branches keep the name of their source.
	PostgresName string `json:"postgresName"`
	// Owner is the PostgreSQL role that all tables belong to.
	Owner string `json:"owner"`
	// Importing means that a dump still has to be imported.
	Importing bool `json:"importing,omitempty"`
	// Since is when the database first opened. The history of its instance does not contain it before.
	Since string `json:"since,omitempty"`
	// Unclosed means that the database lost its NeonDatabase but may still be open. Until it is closed its names are taken.
	Unclosed bool `json:"unclosed,omitempty"`
	// Suffix is appended to the names of the database and its roles while it is closed.
	Suffix string `json:"suffix"`
	// Old are closed copies in the instances that the database moved out of, oldest first.
	Old []Copy `json:"old,omitempty"`
	// Move is set until the database serves in another instance.
	Move *Move `json:"move,omitempty"`
}

// Copy is what a move leaves behind. The history of its instance contains the database from Since to Until.
type Copy struct {
	Instance string `json:"instance"`
	Suffix   string `json:"suffix"`
	Since    string `json:"since"`
	Until    string `json:"until"`
	// State is empty until the copy is to be deleted.
	State Lifecycle `json:"state,omitempty"`
}

// In says whether the copy has data in an instance.
func (c Copy) In(instance string) bool { return c.Instance == instance && c.State != Deleted }

// MoveState is how far a move got.
type MoveState string

const (
	// Preparing: the database serves in the old instance, and nothing was stopped yet.
	Preparing MoveState = "Preparing"
	// Copying: the database is closed.
	Copying MoveState = "Copying"
	// Failed: the database serves in the old instance again, until somebody asks for another attempt.
	Failed MoveState = "Failed"
	// Canceled: the spec asks for something else now.
	Canceled MoveState = "Canceled"
)

// Move takes a database to another instance.
type Move struct {
	To      string    `json:"to"`
	State   MoveState `json:"state"`
	Message string    `json:"message,omitempty"`
	// Until is when the database was closed. From then on the new instance may hold parts of a copy.
	Until string `json:"until,omitempty"`
	// LSN is the end of the WAL of the new instance after the copy.
	LSN string `json:"lsn,omitempty"`
}

// Timelines returns every timeline that belongs to the instance alone, newest first.
func (i Instance) Timelines() []string {
	out := slices.Clone(i.Ancestors)
	out = append(out, i.TimelineID)
	slices.Reverse(out)
	return out
}

// Dependents returns the instances that start on a timeline of the given one, or are about to.
func (s *State) Dependents(instance string) []string {
	own := s.Instances[instance].Timelines()
	var out []string
	for name, i := range s.Instances {
		if src := i.Source; name != instance && src != nil && (slices.Contains(own, src.TimelineID) || src.TimelineID == "" && src.Instance == instance) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// Uses says whether the database belongs to an instance or moves there. A closed copy does not count.
func (d Database) Uses(instance string) bool {
	return d.Instance == instance || d.Move != nil && d.Move.To == instance
}

// Leaves says whether everything that the database has in an instance is being deleted.
func (d Database) Leaves(instance string) bool {
	return d.State == Deleting || !d.Uses(instance) && !slices.ContainsFunc(d.Old, func(c Copy) bool { return c.In(instance) && c.State != Deleting })
}

// Residents returns the databases with data in an instance, and which of them need it running. A closed copy
// needs that only to be deleted.
func (s *State) Residents(instance string) (all, bound []string) {
	for id, d := range s.Databases {
		if !slices.Contains(d.Instances(), instance) {
			continue
		}
		all = append(all, id)
		if d.Name != "" && (d.Uses(instance) || d.State == Deleting || slices.ContainsFunc(d.Old, func(c Copy) bool { return c.In(instance) && c.State == Deleting })) {
			bound = append(bound, id)
		}
	}
	slices.Sort(all)
	slices.Sort(bound)
	return all, bound
}

// Vacate records that nothing of a database is left in an instance. With the last one the database is gone.
func (s *State) Vacate(id, instance string) {
	d, ok := s.Databases[id]
	if !ok {
		return
	}
	for n, c := range d.Old {
		if c.In(instance) {
			d.Old[n].State = Deleted
		}
	}
	if d.Move != nil && d.Move.To == instance {
		d.Move = nil
	}
	if d.Instance == instance {
		d.Instance = ""
	}
	s.Databases[id] = d
	if len(d.Instances()) == 0 {
		delete(s.Databases, id)
	}
}

// Instances returns every instance that may hold data of the database, the current one first.
func (d Database) Instances() []string {
	var out []string
	add := func(name string) {
		if name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	add(d.Instance)
	if d.Move != nil {
		add(d.Move.To)
	}
	for _, c := range d.Old {
		if c.State != Deleted {
			add(c.Instance)
		}
	}
	return out
}

// Operation is a takeover in progress.
type Operation struct {
	RequestID string `json:"requestID"`
	FromEpoch int64  `json:"fromEpoch"`
	// Branches maps an instance to the reserved timeline that continues it.
	Branches map[string]string `json:"branches"`
}

type State struct {
	SchemaVersion     int                 `json:"schemaVersion"`
	Revision          int64               `json:"revision"`
	ClusterID         string              `json:"clusterID"`
	OwnerID           string              `json:"ownerID"`
	Epoch             int64               `json:"epoch"`
	Instances         map[string]Instance `json:"instances"`
	Databases         map[string]Database `json:"databases"`
	TenantGenerations map[string]uint32   `json:"tenantGenerations"`
	// Claims maps component to the UID of its PVC in the current epoch.
	Claims            map[string]string `json:"claims"`
	ActiveOperation   *Operation        `json:"activeOperation,omitempty"`
	CompletedRequests []string          `json:"completedRequests"`
}

func NewState(clusterID, ownerID, requestID string) *State {
	return &State{SchemaVersion: schemaVersion, Revision: 1, ClusterID: clusterID, OwnerID: ownerID, Epoch: 1,
		Instances: map[string]Instance{}, Databases: map[string]Database{}, TenantGenerations: map[string]uint32{}, Claims: map[string]string{},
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
	var schema struct {
		Version int `json:"schemaVersion"`
	}
	if err := json.Unmarshal(body, &schema); err != nil {
		return nil, "", fmt.Errorf("registry is unreadable: %w", err)
	}
	if schema.Version != schemaVersion {
		return nil, "", fmt.Errorf("%w: it has %d and needs %d", ErrSchema, schema.Version, schemaVersion)
	}
	st := &State{}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(st); err != nil {
		return nil, "", fmt.Errorf("registry is unreadable: %w", err)
	}
	if etag == "" {
		return nil, "", errors.New("registry has no ETag")
	}
	if st.ClusterID != s.ClusterID {
		return nil, "", fmt.Errorf("registry belongs to cluster %q", st.ClusterID)
	}
	if st.Instances == nil {
		st.Instances = map[string]Instance{}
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
