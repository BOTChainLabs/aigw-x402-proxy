package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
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

// fakeControl is the control plane: TEE chat models, a normal one, models
// that are not chat models, and the results reported.
type fakeControl struct {
	mu      sync.Mutex
	results map[string]Result
	failing int // result reports to fail with 503 first
	paths   []string
	// started are the orders claimed (or settled before); claims are
	// refused 409 for them, and 503 while down.
	started map[string]bool
	down    bool
	// orders are the orders recorded (POST /x402/orders); refused with 503
	// while noOrders, and with 400 (for good) while refuseOrders.
	orders       map[string]Order
	noOrders     bool
	refuseOrders bool
	// views answer the order query (GET /x402/orders/{id}), as JSON; 503
	// while down.
	views map[string]string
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
	case r.URL.Path == "/models/openai/gpt-oss-120b":
		io.WriteString(w, `{"id":"openai/gpt-oss-120b","context_length":131072,"max_output_length":4096,`+
			`"pricing":{"prompt":"0.000000165","completion":"0.00000066"},"tee":true}`)
	case r.URL.Path == "/models/pearl/glm-5.3":
		// A normal model: no aci_verified.
		io.WriteString(w, `{"id":"pearl/glm-5.3","context_length":131072,"max_output_length":4096,`+
			`"pricing":{"prompt":"0.0000005","completion":"0.0000015"},"tee":false}`)
	case r.URL.Path == "/models/openai/gpt-6.1-terra":
		// A normal model whose upstream refuses max_tokens.
		io.WriteString(w, `{"id":"openai/gpt-6.1-terra","context_length":272000,"max_output_length":128000,`+
			`"max_tokens_param":"max_completion_tokens","pricing":{"prompt":"0.0000011","completion":"0.0000055"},"tee":false}`)
	case r.URL.Path == "/models/test/new-param":
		// A field this proxy does not know.
		io.WriteString(w, `{"id":"test/new-param","context_length":131072,"max_output_length":4096,`+
			`"max_tokens_param":"max_output_tokens","pricing":{"prompt":"0.0000011","completion":"0.0000055"},"tee":false}`)
	case r.URL.Path == "/models/test/small-context":
		// A model whose context, not its output limit, bounds max_tokens;
		// listed without tee, as a control plane before it: a TEE model.
		io.WriteString(w, `{"id":"test/small-context","context_length":1300,"max_output_length":32768,`+
			`"pricing":{"prompt":"0.000000165","completion":"0.00000066"}}`)
	case r.URL.Path == "/models/qwen/qwen3-embedding-8b":
		// As the control plane lists an embedding model: a TEE model too.
		io.WriteString(w, `{"id":"qwen/qwen3-embedding-8b","context_length":32768,"max_output_length":32768,`+
			`"input_modalities":["text"],"output_modalities":["embeddings"],"pricing":{"prompt":"0.000000012","completion":"0"}}`)
	case r.URL.Path == "/models/jaredpalmer/kev-4b":
		// A decision model (/v1/systemone): a TEE model, not a chat model.
		io.WriteString(w, `{"id":"jaredpalmer/kev-4b","context_length":32768,"max_output_length":32768,`+
			`"input_modalities":["text"],"output_modalities":["decisions"],"pricing":{"prompt":"0.00000001","completion":"0.00000001"}}`)
	case strings.HasPrefix(r.URL.Path, "/models/"):
		w.WriteHeader(http.StatusNotFound)
	case r.Method == http.MethodPost && r.URL.Path == "/x402/orders":
		var o Order
		json.NewDecoder(r.Body).Decode(&o)
		if f.noOrders {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if f.refuseOrders {
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":"model is not a chat model of the catalog"}`)
			return
		}
		if f.orders == nil {
			f.orders = map[string]Order{}
		}
		f.orders[o.PaymentOrderID] = o
		io.WriteString(w, `{"status":"CREATED"}`)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/x402/orders/") && strings.HasSuffix(r.URL.Path, "/start"):
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/x402/orders/"), "/start")
		switch {
		case f.down:
			w.WriteHeader(http.StatusServiceUnavailable)
		case f.started[id]:
			w.WriteHeader(http.StatusConflict)
		default:
			f.started[id] = true
			io.WriteString(w, `{}`)
		}
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/x402/orders/"):
		v, ok := f.views[strings.TrimPrefix(r.URL.Path, "/x402/orders/")]
		switch {
		case f.down:
			w.WriteHeader(http.StatusServiceUnavailable)
		case !ok:
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `{"error":"no such order"}`)
		default:
			io.WriteString(w, v)
		}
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

func (f *fakeControl) order(id string) Order {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.orders[id]
}

func (f *fakeControl) result(t *testing.T, id string) Result {
	t.Helper()
	var r Result
	waitFor(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		var ok bool
		r, ok = f.results[id]
		return ok
	})
	return r
}

// fakeGateway checks what every call must carry, and answers with handle.
type fakeGateway struct {
	t      *testing.T
	handle func(w http.ResponseWriter, r *http.Request)
}

func (g *fakeGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Host != teeHost {
		g.t.Errorf("gateway called with Host %q, not GATEWAY_HOST", r.Host)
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
	bodies []string // the request bodies the SDK would bind the payment to
}

func (p *fakePayer) Serve(w http.ResponseWriter, r *http.Request, q *Quote, fulfil Fulfil) {
	body, _ := io.ReadAll(r.Body)
	p.mu.Lock()
	p.bodies = append(p.bodies, string(body))
	p.quotes = append(p.quotes, q)
	id := "ord_" + string(rune('a'+len(p.quotes)-1))
	p.mu.Unlock()
	w.Header().Set("Payment-Response", "paid")
	out := fulfil(r.Context(), w, id)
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
	return newRigPaying(t, handle, func(r *rig, _ *Control, _ *slog.Logger) Payer {
		if pay {
			return r.payer
		}
		return nil
	}, nil)
}

// newRigPaying is a rig whose payer pay makes, with the proxy's control
// plane client, and its config changed by edit (if any).
func newRigPaying(t *testing.T, handle func(w http.ResponseWriter, r *http.Request), pay func(*rig, *Control, *slog.Logger) Payer,
	edit func(*Config)) *rig {
	t.Helper()
	r := &rig{control: &fakeControl{results: map[string]Result{}, started: map[string]bool{}},
		gateway: &fakeGateway{t: t, handle: handle}, payer: &fakePayer{}}
	cs := httptest.NewServer(r.control)
	gs := httptest.NewServer(r.gateway)
	t.Cleanup(cs.Close)
	t.Cleanup(gs.Close)
	cu, _ := url.Parse(cs.URL)
	gu, _ := url.Parse(gs.URL)
	cfg := &Config{GatewayURL: gu, GatewayHost: teeHost, GatewayKey: x402Key, ControlURL: cu, ControlToken: ctrlToken,
		MaxBody: 1 << 20, DefaultMaxTokens: 1024, MaxOutputTokens: 16384}
	if edit != nil {
		edit(cfg)
	}
	log := slog.New(slog.DiscardHandler)
	control := NewControl(cu, ctrlToken, log)
	control.retryBase = 10 * time.Millisecond
	payer := pay(r, control, log)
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

// A TEE model's request reaches the gateway with provider.aci_verified on,
// the client's other preferences kept, and is quoted for that body; a normal
// model's goes as the client sent it. The model is read without ?tee=true:
// normal models are sold too.
func TestChatACIVerified(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	r := newRig(t, func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"req_json","choices":[{"message":{"content":"hello"}}]}`)
	}, true)
	for i, c := range []struct{ body, provider string }{
		// TEE, with the client's own false replaced, any spelling.
		{`{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"provider":{"only":["phala"],"ACI_VERIFIED":false,"aci_verified":false}}`,
			`{"aci_verified":true,"only":["phala"]}`},
		// No tee from the control plane: a TEE model.
		{`{"model":"test/small-context","messages":[{"role":"user","content":"hi"}],"max_tokens":10}`, `{"aci_verified":true}`},
		// Normal: as sent, aci_verified false kept.
		{`{"model":"pearl/glm-5.3","messages":[{"role":"user","content":"hi"}],"provider":{"aci_verified":false,"sort":"price"}}`,
			`{"aci_verified":false,"sort":"price"}`},
		{`{"model":"pearl/glm-5.3","messages":[{"role":"user","content":"hi"}]}`, ``},
	} {
		resp := r.post(t, c.body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("%d: %d", i, resp.StatusCode)
		}
		mu.Lock()
		sent := bodies[i]
		mu.Unlock()
		var got map[string]json.RawMessage
		json.Unmarshal([]byte(sent), &got)
		if string(got["provider"]) != c.provider {
			t.Errorf("%d: provider %s, want %s", i, got["provider"], c.provider)
		}
		if q := r.payer.quote(t, i); q.InputMax != int64(len(sent))+templateTokens {
			t.Errorf("%d: input bound %d for a body of %d bytes", i, q.InputMax, len(sent))
		}
		// The payment is bound to the body as the client sent it.
		r.payer.mu.Lock()
		bound := r.payer.bodies[i]
		r.payer.mu.Unlock()
		if bound != c.body {
			t.Errorf("%d: payment bound to %s", i, bound)
		}
	}
	r.control.mu.Lock()
	defer r.control.mu.Unlock()
	for _, p := range r.control.paths {
		if strings.HasPrefix(p, "GET /models/") && strings.Contains(p, "?") {
			t.Errorf("model read with a query: %s", p)
		}
	}
}

// A model with max_tokens_param gets its bound there, and is quoted for the
// body sent; a field the proxy does not know sells nothing.
func TestChatMaxTokensParam(t *testing.T) {
	var mu sync.Mutex
	var sent string
	r := newRig(t, func(w http.ResponseWriter, req *http.Request) {
		b, _ := io.ReadAll(req.Body)
		mu.Lock()
		sent = string(b)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"req_json","choices":[{"message":{"content":"hello"}}]}`)
	}, true)
	resp := r.post(t, `{"model":"openai/gpt-6.1-terra","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("terra: %d", resp.StatusCode)
	}
	mu.Lock()
	body := sent
	mu.Unlock()
	var got map[string]json.RawMessage
	json.Unmarshal([]byte(body), &got)
	if string(got["max_completion_tokens"]) != "100" || got["max_tokens"] != nil {
		t.Fatalf("sent %s", body)
	}
	if q := r.payer.quote(t, 0); q.InputMax != int64(len(body))+templateTokens || q.OutputMax != 100 {
		t.Fatalf("quote %d/%d for a body of %d bytes", q.InputMax, q.OutputMax, len(body))
	}
	resp = r.post(t, `{"model":"test/new-param","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unknown field: %d", resp.StatusCode)
	}
	r.payer.mu.Lock()
	n := len(r.payer.quotes)
	r.payer.mu.Unlock()
	if n != 1 {
		t.Fatalf("%d quotes", n)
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
	if resp.StatusCode != 429 || !strings.Contains(string(body), "busy") {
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
		"invalid":                        {`{"model":"openai/gpt-oss-120b","messages":[]}`, 400},
		"unknown model":                  {`{"model":"no/such","messages":[{"role":"user","content":"hi"}]}`, 404},
		"embedding model":                {`{"model":"qwen/qwen3-embedding-8b","messages":[{"role":"user","content":"hi"}]}`, 404},
		"decision model":                 {`{"model":"jaredpalmer/kev-4b","messages":[{"role":"user","content":"hi"}]}`, 404},
		"above model limit":              {`{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"max_tokens":5000}`, 400},
		"aci_verified on a normal model": {`{"model":"pearl/glm-5.3","messages":[{"role":"user","content":"hi"}],"provider":{"aci_verified":true}}`, 400},
		"aci_verified, any spelling":     {`{"model":"pearl/glm-5.3","messages":[{"role":"user","content":"hi"}],"provider":{"ACI_Verified":true}}`, 400},
		"provider not an object":         {`{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"provider":"phala"}`, 400},
		"aci_verified not a boolean":     {`{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"provider":{"aci_verified":"yes"}}`, 400},
		"too large":                      {`{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"` + strings.Repeat("a", 1<<20) + `"}]}`, 413},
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
	c := NewControl(cu, ctrlToken, slog.New(slog.DiscardHandler))
	if err := c.reportOnce(context.Background(), "ord_settled", Result{Result: "ok", HTTPStatus: 200}); !errors.Is(err, errFinal) {
		t.Fatalf("409: %v", err)
	}
}

// Receipts: only those this proxy handed out, by receipt id or by the
// answer's id (a stream's only handle), fetched with the x402 key.
func TestReceipts(t *testing.T) {
	r := newRig(t, func(w http.ResponseWriter, req *http.Request) {
		if id, ok := strings.CutPrefix(req.URL.Path, "/v1/aci/receipts/"); ok && (id == "rcpt-00aa" || id == "rcpt-00bb") {
			if req.Header.Get("Authorization") != "Bearer "+x402Key {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			io.WriteString(w, `{"receipt_id":"`+id+`"}`)
			return
		}
		b, _ := io.ReadAll(req.Body)
		req.Body = io.NopCloser(strings.NewReader(string(b)))
		if strings.Contains(req.Header.Get("Accept"), "event-stream") || strings.Contains(string(b), `"stream":true`) {
			sseAnswer(w, req)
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
	if code, body := get("/v1/aci/receipts/req_json"); code != 200 || !strings.Contains(body, "rcpt-00aa") {
		t.Fatalf("by the answer's id: %d %s", code, body)
	}
	for _, id := range []string{"rcpt-other", "req_other", "..", "rcpt-00aa%2F.."} {
		if code, _ := get("/v1/aci/receipts/" + id); code != 404 {
			t.Fatalf("%s: %d", id, code)
		}
	}
	resp = r.post(t, streamBody)
	readStream(t, resp)
	if code, body := get("/v1/aci/receipts/req_sse"); code != 200 || !strings.Contains(body, "rcpt-00bb") {
		t.Fatalf("a stream's, by its answer's id: %d %s", code, body)
	}
}

// Public reads go to the gateway as they are, on the gateway's host, without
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

// A JSON answer longer than the replay limit (logprobs, say) still gives its
// id, which comes first: without it its usage would not be found, and the
// order refunded in full.
func TestChatLongJSON(t *testing.T) {
	r := newRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"req_bigjson","object":"chat.completion","choices":[{"message":{"content":"`+
			strings.Repeat("x", 9<<20)+`"}}],"usage":{"prompt_tokens":1}}`)
	}, true)
	resp := r.post(t, chatBody)
	n, _ := io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if n < 9<<20 {
		t.Fatalf("served %d bytes", n)
	}
	// Over the SDK's result limit it can be neither kept nor served through
	// the payment step, so it is reported as an error: not charged.
	if out := r.payer.outcome(t, 0); !out.Truncated || out.GatewayID != "req_bigjson" || out.Result != "error" {
		t.Fatalf("outcome truncated=%v id=%q result=%s", out.Truncated, out.GatewayID, out.Result)
	}
	if got := r.control.result(t, "ord_a"); got.Result != "error" || got.GatewayRequestID != "req_bigjson" {
		t.Fatalf("reported %+v", got)
	}
}

func TestJSONID(t *testing.T) {
	for body, want := range map[string]string{
		`{"id":"req_1","choices":[]}`:           "req_1",
		`{"object":"x","id":"req_2"}`:           "req_2",
		`{"id":"req_3","choices":[{"message":"`: "req_3", // cut short
		`{"ID":"req_4"}`:                        "",      // exact key only
		`{"choices":[{"id":"inner"}],"x":1}`:    "",      // top level only
		`[1]`:                                   "",
		`{"id":5}`:                              "",
	} {
		if got := jsonID([]byte(body)); got != want {
			t.Errorf("%s: %q", body, got)
		}
	}
}

// An order is answered once, after the control plane let it be: one it
// claimed or settled before (refunded in full, say) gets no answer, and while
// the control plane is down none is started; the gateway is not called and
// nothing is reported. The payment step gets the request body as sent.
func TestChatClaimsTheOrder(t *testing.T) {
	var calls atomic.Int32
	r := newRig(t, func(w http.ResponseWriter, req *http.Request) { calls.Add(1); jsonAnswer(w, req) }, true)

	r.control.mu.Lock()
	r.control.started["ord_a"] = true // the first request's order
	r.control.mu.Unlock()
	resp := r.post(t, chatBody)
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("a claimed order: %d", resp.StatusCode)
	}
	if out := r.payer.outcome(t, 0); !out.Refused || out.Result != "" {
		t.Fatalf("outcome %+v", out)
	}

	r.control.mu.Lock()
	r.control.down = true
	r.control.mu.Unlock()
	resp = r.post(t, chatBody)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || !r.payer.outcome(t, 1).Refused {
		t.Fatalf("control plane down: %d", resp.StatusCode)
	}
	if calls.Load() != 0 {
		t.Fatalf("the gateway was called %d times", calls.Load())
	}

	r.control.mu.Lock()
	r.control.down = false
	r.control.mu.Unlock()
	resp = r.post(t, chatBody)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || calls.Load() != 1 || r.control.result(t, "ord_c").Result != "ok" {
		t.Fatalf("a new order: %d, %d calls", resp.StatusCode, calls.Load())
	}
	r.control.mu.Lock()
	_, reportedA := r.control.results["ord_a"]
	r.control.mu.Unlock()
	if reportedA {
		t.Fatal("a refused order was reported")
	}
	r.payer.mu.Lock()
	defer r.payer.mu.Unlock()
	if r.payer.bodies[2] != chatBody {
		t.Fatalf("the payment step got %q", r.payer.bodies[2])
	}
}

// A report the control plane refuses with a 4xx (but 408 or 429) is not
// retried; Wait sees the reports in flight end.
func TestReportGivesUpOn4xx(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	c := NewControl(u, ctrlToken, slog.New(slog.DiscardHandler))
	c.retryBase = time.Millisecond
	c.Report(context.Background(), "ord_x", Result{Result: "ok", HTTPStatus: 200})
	if !c.Wait(2*time.Second) || hits.Load() != 1 {
		t.Fatalf("%d tries", hits.Load())
	}
}

// Reports in flight at shutdown are waited for, and go on retrying while
// their context lives.
func TestWaitForReports(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, `{}`)
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	c := NewControl(u, ctrlToken, slog.New(slog.DiscardHandler))
	c.retryBase = 5 * time.Millisecond
	c.Report(context.Background(), "ord_y", Result{Result: "ok", HTTPStatus: 200})
	if !c.Wait(2*time.Second) || hits.Load() != 3 {
		t.Fatalf("%d tries", hits.Load())
	}
}

// A paid client that stops reading does not hold the stream: a write that
// waits longer than writeWait ends the answer, as interrupted.
func TestChatClientStopsReading(t *testing.T) {
	old := writeWait
	writeWait = 300 * time.Millisecond
	t.Cleanup(func() { writeWait = old })
	gatewayDone := make(chan struct{})
	r := newRig(t, func(w http.ResponseWriter, req *http.Request) {
		defer close(gatewayDone)
		w.Header().Set("Content-Type", "text/event-stream")
		chunk := "data: {\"id\":\"req_slow\",\"x\":\"" + strings.Repeat("x", 64<<10) + "\"}\n\n"
		for req.Context().Err() == nil {
			if _, err := io.WriteString(w, chunk); err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
	}, true)
	conn, err := net.Dial("tcp", strings.TrimPrefix(r.proxy.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	fmt.Fprintf(conn, "POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s",
		len(streamBody), streamBody)
	// Never read: the proxy's writes block once the socket buffers fill.
	select {
	case <-gatewayDone:
	case <-time.After(20 * time.Second):
		t.Fatal("the stream is still held for a client that stopped reading")
	}
	if out := r.payer.outcome(t, 0); out.Result != "interrupted" || out.GatewayID != "req_slow" {
		t.Fatalf("outcome %s %q", out.Result, out.GatewayID)
	}
}

// A receipt is served for an hour, by either id; then neither is known.
func TestReceiptsExpire(t *testing.T) {
	now := time.Now()
	rc := &receipts{ttl: time.Hour, ids: map[string]handed{}, now: func() time.Time { return now }}
	rc.remember("rcpt-1", "req_1")
	rc.remember("rcpt-2", "")
	for id, want := range map[string]string{"rcpt-1": "rcpt-1", "req_1": "rcpt-1", "rcpt-2": "rcpt-2", "": "", "req_2": ""} {
		if got, ok := rc.lookup(id); got != want || ok != (want != "") {
			t.Fatalf("%q: %q %v", id, got, ok)
		}
	}
	now = now.Add(time.Hour)
	for _, id := range []string{"rcpt-1", "req_1", "rcpt-2"} {
		if _, ok := rc.lookup(id); ok {
			t.Fatalf("%s after an hour", id)
		}
	}
}

// The order query passes on the control plane's order, its known fields
// only; an order it does not have is not found, and it being down is a 503.
func TestOrderQuery(t *testing.T) {
	r := newRig(t, jsonAnswer, true)
	settled := `{"payment_order_id":"ord_9f3a","status":"SETTLED","model":"openai/gpt-oss-120b","chain_id":9688,` +
		`"asset_address":"0x00000000000000000000000000000000000000aa","payer":"0x00000000000000000000000000000000000000b1",` +
		`"settle_tx_hash":"0xpay","paid_units":"1033","charged_units":"281","refund_units":"752",` +
		`"usage":{"prompt_tokens":500,"completion_tokens":300,"cached_tokens":0},"refund":{"status":"CONFIRMED","tx_hash":"0xrefund"},` +
		`"created_at":"2026-12-11T09:00:00Z","settled_at":"2026-12-11T09:16:00Z","review_reason":"internal","price_input":"0.000000165"}`
	r.control.views = map[string]string{
		"ord_9f3a":  settled,
		"ord_new":   `{"payment_order_id":"ord_new","status":"CREATED","model":"openai/gpt-oss-120b","chain_id":9688,"asset_address":"0xaa","payer":null,"settle_tx_hash":null,"paid_units":"1033","charged_units":null,"refund_units":null,"usage":null,"refund":null,"created_at":"2026-12-11T09:00:00Z","settled_at":null}`,
		"ord_other": `{"payment_order_id":"ord_9f3a","status":"SETTLED"}`,
	}
	get := func(id string) (*http.Response, map[string]any) {
		t.Helper()
		resp, err := http.Get(r.proxy.URL + "/v1/x402/orders/" + id)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var out map[string]any
		json.NewDecoder(resp.Body).Decode(&out)
		return resp, out
	}

	resp, out := get("ord_9f3a")
	var want map[string]any
	json.Unmarshal([]byte(settled), &want)
	delete(want, "review_reason")
	delete(want, "price_input")
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "application/json" ||
		resp.Header.Get("Cache-Control") != "no-store" || !reflect.DeepEqual(out, want) {
		t.Fatalf("settled: %d %v\n got %v\nwant %v", resp.StatusCode, resp.Header, out, want)
	}
	resp, out = get("ord_new")
	if v, ok := out["charged_units"]; resp.StatusCode != http.StatusOK || out["status"] != "CREATED" || !ok || v != nil || out["refund"] != nil {
		t.Fatalf("created: %d %v", resp.StatusCode, out)
	}
	if resp, out := get("ord_nobody"); resp.StatusCode != http.StatusNotFound || out["error"].(map[string]any)["type"] != "not_found" {
		t.Fatalf("unknown: %d %v", resp.StatusCode, out)
	}
	// An id the control plane would refuse is not asked about.
	before := len(r.control.paths)
	if resp, _ := get("ord%21x"); resp.StatusCode != http.StatusNotFound || len(r.control.paths) != before {
		t.Fatalf("invalid id: %d, control plane asked %v", resp.StatusCode, r.control.paths[before:])
	}
	// Another order than asked for: not passed on.
	if resp, _ := get("ord_other"); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("another order: %d", resp.StatusCode)
	}
	r.control.mu.Lock()
	r.control.down = true
	r.control.mu.Unlock()
	if resp, out := get("ord_9f3a"); resp.StatusCode != http.StatusServiceUnavailable || out["error"].(map[string]any)["type"] != "service_unavailable" {
		t.Fatalf("control plane down: %d %v", resp.StatusCode, out)
	}
	if got := r.control.paths[len(r.control.paths)-1]; got != "GET /x402/orders/ord_9f3a" {
		t.Fatalf("asked the control plane %q", got)
	}
}
