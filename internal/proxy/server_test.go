package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	teeHost    = "aigw-gateway.botchain.ai"
	x402Key    = "sk-bcai-x402"
	ctrlToken  = "control-token-for-tests-0123456789"
	chatBody   = `{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`
	streamBody = `{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"max_tokens":100,"stream":true}`
)

// fakeControl is the control plane: one TEE model, and the results reported.
type fakeControl struct {
	mu      sync.Mutex
	results map[string]Result
	failing int // result reports to fail with 503 first
	paths   []string
}

func (f *fakeControl) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.paths = append(f.paths, r.Method+" "+r.URL.RequestURI())
	if r.Header.Get("Authorization") != "Bearer "+ctrlToken {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch {
	case r.URL.Path == "/models/openai/gpt-oss-120b" && r.URL.Query().Get("tee") == "true":
		io.WriteString(w, `{"id":"openai/gpt-oss-120b","context_length":131072,"max_output_length":4096,`+
			`"pricing":{"prompt":"0.000000165","completion":"0.00000066"}}`)
	case r.URL.Path == "/models/qwen/qwen3-embedding-8b" && r.URL.Query().Get("tee") == "true":
		// As the control plane lists an embedding model: a TEE model too.
		io.WriteString(w, `{"id":"qwen/qwen3-embedding-8b","context_length":32768,"max_output_length":32768,`+
			`"input_modalities":["text"],"output_modalities":["embeddings"],"pricing":{"prompt":"0.000000012","completion":"0"}}`)
	case strings.HasPrefix(r.URL.Path, "/models/"):
		w.WriteHeader(http.StatusNotFound)
	case strings.HasPrefix(r.URL.Path, "/x402/orders/") && strings.HasSuffix(r.URL.Path, "/result"):
		if f.failing > 0 {
			f.failing--
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var res Result
		json.NewDecoder(r.Body).Decode(&res)
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/x402/orders/"), "/result")
		if id == "ord_settled" {
			w.WriteHeader(http.StatusConflict)
			return
		}
		f.results[id] = res
		io.WriteString(w, `{}`)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeControl) result(t *testing.T, id string) Result {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		r, ok := f.results[id]
		f.mu.Unlock()
		if ok {
			return r
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("no result reported for %s", id)
	return Result{}
}

// fakeGateway checks what every call must carry, and answers with handle.
type fakeGateway struct {
	t      *testing.T
	handle func(w http.ResponseWriter, r *http.Request)
}

func (g *fakeGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Host != teeHost {
		g.t.Errorf("gateway called with Host %q: x402 must only reach TEE upstreams", r.Host)
	}
	if strings.Contains(r.Header.Get("Authorization"), "client") || r.Header.Get("Payment-Signature") != "" {
		g.t.Errorf("client credentials reached the gateway: %v", r.Header)
	}
	g.handle(w, r)
}

// fakePayer is paid at once: it calls fulfil with an order of its own.
type fakePayer struct {
	mu     sync.Mutex
	quotes []*Quote
	outs   []Outcome
}

func (p *fakePayer) Serve(w http.ResponseWriter, r *http.Request, q *Quote, fulfil Fulfil) {
	p.mu.Lock()
	p.quotes = append(p.quotes, q)
	id := "ord_" + string(rune('a'+len(p.quotes)-1))
	p.mu.Unlock()
	out := fulfil(w, id, http.Header{"Payment-Response": {"paid"}})
	p.mu.Lock()
	p.outs = append(p.outs, out)
	p.mu.Unlock()
}

// quote and outcome wait for the i-th paid request's quote and outcome.
func (p *fakePayer) quote(t *testing.T, i int) *Quote {
	t.Helper()
	var q *Quote
	waitFor(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.quotes) > i {
			q = p.quotes[i]
		}
		return q != nil
	})
	return q
}

func (p *fakePayer) outcome(t *testing.T, i int) Outcome {
	t.Helper()
	var out *Outcome
	waitFor(t, func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		if len(p.outs) > i {
			out = &p.outs[i]
		}
		return out != nil
	})
	return *out
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatal("timed out")
}

type rig struct {
	control *fakeControl
	gateway *fakeGateway
	payer   *fakePayer
	proxy   *httptest.Server
}

func newRig(t *testing.T, handle func(w http.ResponseWriter, r *http.Request), pay bool) *rig {
	t.Helper()
	r := &rig{control: &fakeControl{results: map[string]Result{}}, gateway: &fakeGateway{t: t, handle: handle}, payer: &fakePayer{}}
	cs := httptest.NewServer(r.control)
	gs := httptest.NewServer(r.gateway)
	t.Cleanup(cs.Close)
	t.Cleanup(gs.Close)
	cu, _ := url.Parse(cs.URL)
	gu, _ := url.Parse(gs.URL)
	cfg := &Config{GatewayURL: gu, GatewayHost: teeHost, GatewayKey: x402Key, ControlURL: cu, ControlToken: ctrlToken,
		MaxBody: 1 << 20, DefaultMaxTokens: 1024}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	control := NewControl(cu, ctrlToken, log)
	control.retryBase = 10 * time.Millisecond
	var payer Payer
	if pay {
		payer = r.payer
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	r.proxy = httptest.NewServer(NewServer(ctx, cfg, control, NewGateway(gu, teeHost, x402Key), payer, log).Handler())
	t.Cleanup(r.proxy.Close)
	return r
}

func (r *rig) post(t *testing.T, body string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, r.proxy.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer client-key")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func jsonAnswer(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer "+x402Key {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var req map[string]any
	json.NewDecoder(r.Body).Decode(&req)
	if req["max_tokens"] != float64(100) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Receipt-Id", "rcpt-00aa")
	w.Header().Set("X-ACI-Version", "1")
	io.WriteString(w, `{"id":"req_json","choices":[{"message":{"content":"hello"}}],"usage":{"prompt_tokens":9,"completion_tokens":1}}`)
}

func TestChatJSON(t *testing.T) {
	r := newRig(t, jsonAnswer, true)
	resp := r.post(t, chatBody)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"id":"req_json"`) || resp.Header.Get("Payment-Response") != "paid" ||
		resp.Header.Get("X-Receipt-Id") != "rcpt-00aa" || resp.Header.Get("X-ACI-Version") != "1" {
		t.Fatalf("%d %s %v", resp.StatusCode, body, resp.Header)
	}
	// Quoted at the control plane's prices: the forwarded body's bytes + 256
	// in, 100 out.
	q := r.payer.quote(t, 0)
	if q.Model != "openai/gpt-oss-120b" || q.OutputMax != 100 || q.InputMax < 256 || q.AmountUnits < 1 || q.Stream {
		t.Fatalf("quote %+v", q)
	}
	if out := r.payer.outcome(t, 0); out.Result != "ok" || string(out.Body) != string(body) || out.GatewayID != "req_json" {
		t.Fatalf("outcome %+v", out)
	}
	if got := r.control.result(t, "ord_a"); got != (Result{GatewayRequestID: "req_json", Result: "ok", HTTPStatus: 200}) {
		t.Fatalf("reported %+v", got)
	}
}

// The gateway's error is the client's, without the payment's header, and
// reported as an error: refunded in full.
func TestChatGatewayError(t *testing.T) {
	r := newRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"message":"busy"}}`)
	}, true)
	resp := r.post(t, chatBody)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 429 || !strings.Contains(string(body), "busy") || resp.Header.Get("Payment-Response") != "" {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if got := r.control.result(t, "ord_a"); got.Result != "error" || got.HTTPStatus != 429 {
		t.Fatalf("reported %+v", got)
	}
}

// A stream reaches the client as the gateway writes it, not when it ends.
func TestChatStream(t *testing.T) {
	release := make(chan struct{})
	r := newRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"id\":\"req_sse\",\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-release
		io.WriteString(w, "data: {\"id\":\"req_sse\",\"choices\":[{\"delta\":{\"content\":\"llo\"}}]}\n\ndata: [DONE]\n\n")
	}, true)
	resp := r.post(t, streamBody)
	defer resp.Body.Close()
	rd := bufio.NewReader(resp.Body)
	first, err := rd.ReadString('\n')
	if err != nil || !strings.Contains(first, `"he"`) {
		t.Fatalf("first chunk %q %v", first, err)
	}
	close(release) // only now does the gateway finish
	rest, _ := io.ReadAll(rd)
	if !strings.Contains(string(rest), "[DONE]") || resp.Header.Get("Payment-Response") != "paid" {
		t.Fatalf("rest %q", rest)
	}
	got := r.control.result(t, "ord_a")
	if got != (Result{GatewayRequestID: "req_sse", Result: "ok", HTTPStatus: 200}) {
		t.Fatalf("reported %+v", got)
	}
	if out := r.payer.outcome(t, 0); !strings.Contains(string(out.Body), "[DONE]") || out.Truncated {
		t.Fatalf("kept %q", out.Body)
	}
}

// A client that leaves mid-stream cancels the gateway call; the outcome is
// interrupted (charged by the usage the gateway reports).
func TestChatStreamClientLeaves(t *testing.T) {
	cancelled := make(chan struct{})
	r := newRig(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"id\":\"req_left\",\"choices\":[]}\n\n")
		w.(http.Flusher).Flush()
		<-req.Context().Done()
		close(cancelled)
	}, true)
	resp := r.post(t, streamBody)
	bufio.NewReader(resp.Body).ReadString('\n')
	resp.Body.Close()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("the gateway call was not cancelled when the client left")
	}
	if got := r.control.result(t, "ord_a"); got.Result != "interrupted" || got.GatewayRequestID != "req_left" {
		t.Fatalf("reported %+v", got)
	}
}

// A stream cut off by the gateway, without [DONE], is interrupted.
func TestChatStreamCutOff(t *testing.T) {
	r := newRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"id\":\"req_cut\",\"choices\":[]}\n\n")
	}, true)
	resp := r.post(t, streamBody)
	io.ReadAll(resp.Body)
	resp.Body.Close()
	if got := r.control.result(t, "ord_a"); got.Result != "interrupted" {
		t.Fatalf("reported %+v", got)
	}
}

func TestChatRefusedBeforePayment(t *testing.T) {
	r := newRig(t, jsonAnswer, true)
	for name, c := range map[string]struct {
		body string
		code int
	}{
		"invalid":           {`{"model":"openai/gpt-oss-120b","messages":[]}`, 400},
		"unknown model":     {`{"model":"no/such","messages":[{"role":"user","content":"hi"}]}`, 404},
		"embedding model":   {`{"model":"qwen/qwen3-embedding-8b","messages":[{"role":"user","content":"hi"}]}`, 404},
		"above model limit": {`{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"max_tokens":5000}`, 400},
		"too large":         {`{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"` + strings.Repeat("a", 1<<20) + `"}]}`, 413},
	} {
		resp := r.post(t, c.body)
		resp.Body.Close()
		if resp.StatusCode != c.code {
			t.Errorf("%s: %d", name, resp.StatusCode)
		}
	}
	r.payer.mu.Lock()
	n := len(r.payer.quotes)
	r.payer.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d quotes reached the payment", n)
	}
	// Without the payment step nothing is sold.
	off := newRig(t, jsonAnswer, false)
	if resp := off.post(t, chatBody); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("no payer: %d", resp.StatusCode)
	}
}

// The control plane down for a while: the report is retried until it is
// taken; a refusal is not retried.
func TestResultReportRetries(t *testing.T) {
	r := newRig(t, jsonAnswer, true)
	r.control.failing = 3
	resp := r.post(t, chatBody)
	resp.Body.Close()
	if got := r.control.result(t, "ord_a"); got.Result != "ok" {
		t.Fatalf("reported %+v", got)
	}
	cs := httptest.NewServer(r.control)
	defer cs.Close()
	cu, _ := url.Parse(cs.URL)
	c := NewControl(cu, ctrlToken, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := c.reportOnce(context.Background(), "ord_settled", Result{Result: "ok", HTTPStatus: 200}); !errors.Is(err, errFinal) {
		t.Fatalf("409: %v", err)
	}
}

// Receipts: only those this proxy handed out, fetched with the x402 key.
func TestReceipts(t *testing.T) {
	r := newRig(t, func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/v1/aci/receipts/rcpt-00aa" {
			if req.Header.Get("Authorization") != "Bearer "+x402Key {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			io.WriteString(w, `{"receipt_id":"rcpt-00aa"}`)
			return
		}
		jsonAnswer(w, req)
	}, true)
	get := func(path string) (int, string) {
		resp, err := http.Get(r.proxy.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, _ := get("/v1/aci/receipts/rcpt-00aa"); code != 404 {
		t.Fatalf("before the call: %d", code)
	}
	resp := r.post(t, chatBody)
	resp.Body.Close()
	if code, body := get("/v1/aci/receipts/rcpt-00aa"); code != 200 || !strings.Contains(body, "rcpt-00aa") {
		t.Fatalf("after the call: %d %s", code, body)
	}
	if code, _ := get("/v1/aci/receipts/rcpt-other"); code != 404 {
		t.Fatalf("someone else's: %d", code)
	}
}

// Public reads go to the gateway as they are, on the TEE-only host, without
// credentials; other paths are not served.
func TestPassThrough(t *testing.T) {
	r := newRig(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get("Authorization") != "" {
			t.Errorf("credentials on a public read: %s", req.URL.Path)
		}
		io.WriteString(w, req.URL.RequestURI())
	}, true)
	for path, want := range map[string]string{
		"/v1/models":                   "/v1/models",
		"/v1/aci/attestation?nonce=ab": "/v1/aci/attestation?nonce=ab",
		"/v1/aci/sessions":             "/v1/aci/sessions",
		"/v1/aci/sessions/s-1":         "/v1/aci/sessions/s-1",
	} {
		resp, _ := http.Get(r.proxy.URL + path)
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || string(b) != want {
			t.Errorf("%s: %d %s", path, resp.StatusCode, b)
		}
	}
	for _, path := range []string{"/v1/embeddings", "/v1/admin/upstreams", "/v1/aci/sessions/a%2F..%2Fb"} {
		resp, _ := http.Get(r.proxy.URL + path)
		resp.Body.Close()
		if resp.StatusCode != 404 && resp.StatusCode != 405 {
			t.Errorf("%s: %d", path, resp.StatusCode)
		}
	}
}

// A stream longer than the replay limit is served in full, kept as
// truncated.
func TestChatLongStream(t *testing.T) {
	r := newRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"id\":\"req_long\"}\n\n")
		io.WriteString(w, "data: "+strings.Repeat("x", 9<<20)+"\n\ndata: [DONE]\n\n")
	}, true)
	resp := r.post(t, streamBody)
	n, _ := io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if n < 9<<20 {
		t.Fatalf("served %d bytes", n)
	}
	if out := r.payer.outcome(t, 0); !out.Truncated || out.Body != nil || out.GatewayID != "req_long" {
		t.Fatalf("outcome truncated=%v body=%d id=%q", out.Truncated, len(out.Body), out.GatewayID)
	}
}
