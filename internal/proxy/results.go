package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	agentpay "github.com/BOTChainLabs/agentpay-provider-go"
)

// Results keeps the answers of paid requests on the CVM's encrypted volume,
// one file per result key (which names the payment order), for ttl: a retry
// of the same order is answered from here, without running the model again,
// across restarts of the proxy and of the CVM. It is the provider SDK's
// FulfillmentResultStore: the same key with the same result is accepted
// again, with another result refused.
type Results struct {
	dir string
	ttl time.Duration
	now func() time.Time
	mu  sync.Mutex // orders a Save's check and write
}

var _ agentpay.FulfillmentResultStore = (*Results)(nil)

// maxResult is the provider SDK's result limit.
const maxResult = 8 << 20

// NewResults keeps results in dir, created if missing, readable by the
// proxy's user only.
func NewResults(dir string, ttl time.Duration) (*Results, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("results directory: %w", err)
	}
	return &Results{dir: dir, ttl: ttl, now: time.Now}, nil
}

// stored is a result as written: its key too, so a file is never taken for
// another key's.
type stored struct {
	Key     string      `json:"key"`
	Status  int         `json:"status"`
	Header  http.Header `json:"header"`
	Body    []byte      `json:"body"`
	SavedAt time.Time   `json:"saved_at"`
}

func (s *Results) path(key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(s.dir, hex.EncodeToString(sum[:])+".json")
}

// Load returns the result under key, or agentpay.ErrFulfillmentResultNotFound
// when there is none, or it has expired.
func (s *Results) Load(_ context.Context, key string) (agentpay.FulfillmentResult, error) {
	st, err := s.read(key)
	if err != nil {
		return agentpay.FulfillmentResult{}, err
	}
	return agentpay.FulfillmentResult{StatusCode: st.Status, Header: st.Header, Body: st.Body}, nil
}

func (s *Results) read(key string) (*stored, error) {
	raw, err := os.ReadFile(s.path(key))
	if errors.Is(err, os.ErrNotExist) {
		return nil, agentpay.ErrFulfillmentResultNotFound
	}
	if err != nil {
		return nil, err
	}
	var st stored
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("result file of %s: %w", key, err)
	}
	if st.Key != key || s.now().Sub(st.SavedAt) >= s.ttl {
		return nil, agentpay.ErrFulfillmentResultNotFound
	}
	return &st, nil
}

// Save keeps a result under key. The same result again is accepted;
// another one, while the first is kept, is agentpay.ErrFulfillmentResultConflict.
// The file is written whole, then renamed into place: a crash leaves the
// old file or the new one, never a part.
func (s *Results) Save(_ context.Context, key string, r agentpay.FulfillmentResult) error {
	if key == "" || len(key) > 512 || strings.ContainsAny(key, "\x00\r\n") {
		return agentpay.ErrFulfillmentResultInvalid
	}
	if len(r.Body) > maxResult {
		return agentpay.ErrFulfillmentResultTooLarge
	}
	if r.StatusCode == 0 {
		r.StatusCode = http.StatusOK
	}
	if r.StatusCode < 100 || r.StatusCode > 599 {
		return agentpay.ErrFulfillmentResultInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	had, err := s.read(key)
	switch {
	case err == nil:
		if had.Status != r.StatusCode || !sameHeader(had.Header, r.Header) || string(had.Body) != string(r.Body) {
			return agentpay.ErrFulfillmentResultConflict
		}
		return nil
	case !errors.Is(err, agentpay.ErrFulfillmentResultNotFound):
		return err
	}
	raw, err := json.Marshal(stored{Key: key, Status: r.StatusCode, Header: r.Header, Body: r.Body, SavedAt: s.now()})
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(s.dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // a no-op once renamed
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), s.path(key))
}

func sameHeader(a, b http.Header) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return maps.EqualFunc(a, b, func(x, y []string) bool { return reflect.DeepEqual(x, y) })
}

// Sweep deletes the results older than ttl, and temporary files left by a
// crash, and returns how many it deleted.
func (s *Results) Sweep() int {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range entries {
		if !e.IsDir() && s.sweep(filepath.Join(s.dir, e.Name()), strings.HasPrefix(e.Name(), ".tmp-")) {
			n++
		}
	}
	return n
}

// sweep deletes one file if it is expired, under the lock Save holds: a
// result saved again under an expired key is not deleted as it is written.
func (s *Results) sweep(path string, tmp bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	// Files are written once, so their time is when they were saved.
	age := s.now().Sub(info.ModTime())
	if age >= s.ttl || (tmp && age >= time.Minute) {
		return os.Remove(path) == nil
	}
	return false
}

// RunSweep sweeps every interval until ctx ends.
func (s *Results) RunSweep(ctx context.Context, interval time.Duration, log *slog.Logger) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if n := s.Sweep(); n > 0 {
				log.Info("x402: expired results deleted", "count", n)
			}
		}
	}
}
