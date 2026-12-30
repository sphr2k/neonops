// Package registrytest provides an in-memory bucket.
package registrytest

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/sphr2k/neonops/internal/registry"
)

type Bucket struct {
	mu   sync.Mutex
	rev  int
	data map[string][]byte
	etag map[string]string
	// GetErr, ListErr fail reads. LosePut stores the object but reports this error once.
	GetErr, ListErr, LosePut error
}

func New() *Bucket { return &Bucket{data: map[string][]byte{}, etag: map[string]string{}} }

func (b *Bucket) Get(_ context.Context, key string) ([]byte, string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.GetErr != nil {
		return nil, "", b.GetErr
	}
	if d, ok := b.data[key]; ok {
		return d, b.etag[key], nil
	}
	return nil, "", registry.ErrNotFound
}

func (b *Bucket) Put(_ context.Context, key string, body []byte, ifMatch string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.etag[key] != ifMatch {
		return registry.ErrConflict
	}
	b.rev++
	b.data[key], b.etag[key] = body, strconv.Itoa(b.rev)
	err := b.LosePut
	b.LosePut = nil
	return err
}

func (b *Bucket) List(_ context.Context, prefix string, _ int32) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ListErr != nil {
		return nil, b.ListErr
	}
	var keys []string
	for k := range b.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func (b *Bucket) Set(key, body string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rev++
	b.data[key], b.etag[key] = []byte(body), strconv.Itoa(b.rev)
}

func (b *Bucket) Delete(_ context.Context, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.data, key)
	delete(b.etag, key)
	return nil
}
