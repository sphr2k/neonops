package registry

import "time"

const dumpLayout = "20060102T150405Z.dump"

// DumpName is the object name of a dump uploaded at t.
func DumpName(t time.Time) string { return t.UTC().Format(dumpLayout) }

// NewestDump returns the newest dump uploaded up to a time, or "".
func NewestDump(names []string, until time.Time) string {
	var newest string
	var at time.Time
	for _, n := range names {
		if t, err := time.Parse(dumpLayout, n); err == nil && !t.After(until) && (newest == "" || t.After(at)) {
			newest, at = n, t
		}
	}
	return newest
}
