package proxy

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	agentpay "github.com/BOTChainLabs/agentpay-provider-go"
)

func TestResults(t *testing.T) {
	dir := t.TempDir()
	s, err := NewResults(filepath.Join(dir, "results"), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	s.now = func() time.Time { return now }
	ctx := context.Background()
	key := "agentpay-result://proj/ord_1/response"
	r := agentpay.FulfillmentResult{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: []byte("data: {}\n\n")}
	if _, err := s.Load(ctx, key); !errors.Is(err, agentpay.ErrFulfillmentResultNotFound) {
		t.Fatalf("empty: %v", err)
	}
	if err := s.Save(ctx, key, r); err != nil {
		t.Fatal(err)
	}
	got, err := s.Load(ctx, key)
	if err != nil || got.StatusCode != 200 || string(got.Body) != string(r.Body) || got.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("load: %+v %v", got, err)
	}
	if err := s.Save(ctx, key, r); err != nil {
		t.Fatalf("same again: %v", err)
	}
	other := r
	other.Body = []byte("data: {\"x\":1}\n\n")
	if err := s.Save(ctx, key, other); !errors.Is(err, agentpay.ErrFulfillmentResultConflict) {
		t.Fatalf("another result: %v", err)
	}
	// Only the proxy's user can read the volume's results.
	info, _ := os.Stat(filepath.Join(dir, "results"))
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("mode %v", info.Mode().Perm())
	}
	// Restarted: a new store over the same directory still has it.
	again, _ := NewResults(filepath.Join(dir, "results"), time.Hour)
	if got, err := again.Load(ctx, key); err != nil || string(got.Body) != string(r.Body) {
		t.Fatalf("after a restart: %v", err)
	}
	// Expired: gone for Load, replaceable, then swept.
	now = now.Add(time.Hour + time.Second)
	if _, err := s.Load(ctx, key); !errors.Is(err, agentpay.ErrFulfillmentResultNotFound) {
		t.Fatalf("expired: %v", err)
	}
	os.WriteFile(filepath.Join(dir, "results", ".tmp-crashed"), []byte("x"), 0o600)
	os.Chtimes(filepath.Join(dir, "results", ".tmp-crashed"), now.Add(-2*time.Minute), now.Add(-2*time.Minute))
	if n := s.Sweep(); n != 2 {
		t.Fatalf("swept %d", n)
	}
	if err := s.Save(ctx, key, other); err != nil {
		t.Fatalf("after expiry: %v", err)
	}
	for name, c := range map[string]struct {
		key string
		r   agentpay.FulfillmentResult
		err error
	}{
		"no key":     {"", r, agentpay.ErrFulfillmentResultInvalid},
		"newline":    {"a\nb", r, agentpay.ErrFulfillmentResultInvalid},
		"too large":  {"k", agentpay.FulfillmentResult{Body: make([]byte, maxResult+1)}, agentpay.ErrFulfillmentResultTooLarge},
		"bad status": {"k", agentpay.FulfillmentResult{StatusCode: 99}, agentpay.ErrFulfillmentResultInvalid},
	} {
		if err := s.Save(ctx, c.key, c.r); !errors.Is(err, c.err) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// No status means 200, as the SDK has it.
	if err := s.Save(ctx, "k2", agentpay.FulfillmentResult{Body: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Load(ctx, "k2"); got.StatusCode != 200 {
		t.Fatalf("status %d", got.StatusCode)
	}
}
