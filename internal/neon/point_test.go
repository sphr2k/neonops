package neon

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A root with commits, a branch at 0/200, and a branch of that branch at 0/300.
func TestPointAt(t *testing.T) {
	answers := map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer token" {
			t.Error("no token")
		}
		id, lookup := strings.CutSuffix(strings.TrimPrefix(r.URL.Path, "/v1/tenant/t/timeline/"), "/get_lsn_by_timestamp")
		if lookup {
			lsn, kind, _ := strings.Cut(answers[id], " ")
			_, _ = fmt.Fprintf(w, `{"lsn":%q,"kind":%q}`, lsn, kind)
			return
		}
		ancestor := map[string]string{"root": `null,"ancestor_lsn":null`, "child": `"root","ancestor_lsn":"0/200"`, "leaf": `"child","ancestor_lsn":"0/300"`}[id]
		_, _ = fmt.Fprintf(w, `{"tenant_id":"t","timeline_id":%q,"state":"Active","last_record_lsn":"0/400","ancestor_timeline_id":%s}`, id, ancestor)
	}))
	defer srv.Close()
	for _, tc := range []struct{ name, leaf, child, root, want string }{
		{"own history", "0/350 present", "", "", "leaf@0/350"},
		{"no newer commit", "0/400 future", "", "", "leaf@0/400 latest"},
		{"in the parent", "0/300 past", "0/250 present", "", "child@0/250"},
		{"two levels up", "0/300 past", "0/200 nodata", "0/100 present", "root@0/100"},
		{"after the branch point, before the first own commit", "0/300 past", "0/380 present", "", "leaf@0/300"},
		{"the same with an idle parent", "0/300 past", "0/300 future", "", "leaf@0/300"},
		{"own history was collected", "0/320 past", "0/250 present", "", "none"},
		{"before the root", "0/300 past", "0/200 past", "0/50 past", "none"},
	} {
		answers = map[string]string{"leaf": tc.leaf, "child": tc.child, "root": tc.root}
		p, err := NewPageserver(srv.URL, "token").PointAt(context.Background(), "t", "leaf", time.Now())
		got := "none"
		if err == nil {
			if got = p.Timeline + "@" + p.LSN.String(); p.Latest {
				got += " latest"
			}
		} else if !errors.Is(err, ErrNoHistory) {
			got = err.Error()
		}
		if got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestLSN(t *testing.T) {
	var l LSN
	if err := l.UnmarshalText([]byte("1A/2B3C4D5E")); err != nil || l != 0x1A2B3C4D5E || l.String() != "1A/2B3C4D5E" {
		t.Fatal(l, err)
	}
	if l.UnmarshalText([]byte("nonsense")) == nil {
		t.Fatal("accepted nonsense")
	}
}

func TestTokens(t *testing.T) {
	private, public, err := GenerateKeys()
	if err != nil {
		t.Fatal(err)
	}
	keys, err := ParseKeys(private)
	if err != nil {
		t.Fatal(err)
	}
	token := keys.TenantToken("abc")
	if token != keys.TenantToken("abc") {
		t.Fatal("a changing token would restart computes")
	}
	block, _ := pem.Decode(public)
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	i := strings.LastIndex(token, ".")
	sig, err := base64.RawURLEncoding.DecodeString(token[i+1:])
	if err != nil || !ed25519.Verify(key.(ed25519.PublicKey), []byte(token[:i]), sig) {
		t.Fatal("invalid signature", err)
	}
	claims, _ := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[1])
	if string(claims) != `{"scope":"tenant","tenant_id":"abc"}` {
		t.Fatalf("%s", claims)
	}
}
