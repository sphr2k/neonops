package neon

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/sphr2k/neonops/internal/registry"
)

// VerifyRemoteTimeline checks that the newest index of a timeline exists and
// that every layer it references is present. A fresh branch has no layers of its own.
func VerifyRemoteTimeline(ctx context.Context, objects registry.Objects, tenant, timeline string, branch bool) error {
	prefix := fmt.Sprintf("pageserver/tenants/%s/timelines/%s/", tenant, timeline)
	keys, err := objects.List(ctx, prefix, 0)
	if err != nil {
		return err
	}
	present := map[string]bool{}
	index, newest := "", int64(-1)
	for _, k := range keys {
		name := strings.TrimPrefix(k, prefix)
		present[name] = true
		if gen, ok := strings.CutPrefix(name, "index_part.json-"); ok {
			if g, err := strconv.ParseInt(gen, 16, 64); err == nil && g > newest {
				index, newest = k, g
			}
		}
	}
	if index == "" {
		return fmt.Errorf("timeline %s/%s has no remote index", tenant, timeline)
	}
	body, _, err := objects.Get(ctx, index)
	if err != nil {
		return err
	}
	var part struct {
		DeletedAt *string `json:"deleted_at"`
		Layers    map[string]struct {
			Generation *uint32 `json:"generation"`
		} `json:"layer_metadata"`
	}
	if err := json.Unmarshal(body, &part); err != nil {
		return fmt.Errorf("index %s: %w", index, err)
	}
	if part.DeletedAt != nil {
		return fmt.Errorf("timeline %s/%s is marked deleted", tenant, timeline)
	}
	if len(part.Layers) == 0 && !branch {
		return fmt.Errorf("index %s references no layers", index)
	}
	for name, l := range part.Layers {
		if l.Generation != nil {
			name += fmt.Sprintf("-%08x", *l.Generation)
		}
		if !present[name] {
			return fmt.Errorf("timeline %s/%s: layer %s is missing", tenant, timeline, name)
		}
	}
	return nil
}
