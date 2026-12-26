package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	agentpay "github.com/BOTChainLabs/agentpay-provider-go"
	"github.com/x402-foundation/x402/go/v2/types"
)

// fakeAgentPay is AgentPay as the SDK reaches it, after the SDK's example
// provider test (examples/x402-test-provider): per-request quotes, orders,
// settlement and hash-only fulfilment.
type fakeAgentPay struct {
	mu      sync.Mutex
	quotes  *agentpay.MemoryQuoteClient
	orders  map[string]*fakeOrder // by payment identifier
	pending bool                  // settlements stay pending
	// recorded reports whether the control plane has the order: AgentPay
	// must never settle one it does not.
	recorded                     func(id string) bool
	prepares, settles, completes int
	fails                        []agentpay.FailFulfillmentInput
}

type fakeOrder struct {
	id, payment, state, resultHash, lease string
	leaseVersion                          int64
}

func newFakeAgentPay() *fakeAgentPay {
	return &fakeAgentPay{quotes: agentpay.NewMemoryQuoteClient(), orders: map[string]*fakeOrder{}}
}

const (
	payAsset   = "0x00000000000000000000000000000000000000aa"
	payReceive = "0x00000000000000000000000000000000000000bb"
	payResp    = "eyJzdWNjZXNzIjp0cnVlfQ==" // {"success":true}
)

func (f *fakeAgentPay) LoadRuntimeConfig(context.Context) (agentpay.RuntimeConfig, error) {
	return agentpay.RuntimeConfig{ServiceID: "svc_chat", ConfigVersion: 1, PricingMode: agentpay.PricingModePerRequest,
		FulfillmentMode: agentpay.FulfillmentModeDigest,
		PaymentRequired: types.PaymentRequired{X402Version: 2, Resource: &types.ResourceInfo{URL: "https://aigw-x402.test/v1/chat/completions"}},
		PaymentProfile: &agentpay.PaymentProfile{Scheme: "exact", Network: "eip155:968", AssetAddress: payAsset,
			ReceiverAddress: payReceive, TransferMethod: "permit2", PaymentFlow: "upfront"}}, nil
}

func (f *fakeAgentPay) CreateQuote(ctx context.Context, in agentpay.CreateQuoteInput) (agentpay.AuthoritativeQuote, error) {
	return f.quotes.CreateQuote(ctx, in)
}

func (f *fakeAgentPay) GetQuote(ctx context.Context, id string) (agentpay.AuthoritativeQuote, error) {
	return f.quotes.GetQuote(ctx, id)
}

func (f *fakeAgentPay) Prepare(_ context.Context, in agentpay.PreparePaymentOrderInput) (agentpay.PreparedPaymentOrder, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prepares++
	if o, ok := f.orders[in.PaymentIdentifier]; ok {
		// Settled by an earlier attempt: PAID, no settlement lease.
		return agentpay.PreparedPaymentOrder{PaymentOrderID: o.id, ServiceID: "svc_chat", ConfigVersion: 1, PaymentStatus: "PAID"}, nil
	}
	o := &fakeOrder{id: fmt.Sprintf("ord_%d", len(f.orders)+1), payment: in.PaymentIdentifier, state: "PENDING"}
	f.orders[in.PaymentIdentifier] = o
	exp := time.Now().Add(time.Minute)
	return agentpay.PreparedPaymentOrder{PaymentOrderID: o.id, ServiceID: "svc_chat", ConfigVersion: 1, PaymentStatus: "PREPARED",
		SettlementLeaseToken: "lease_settle", SettlementLeaseAcquired: true, SettlementLeaseExpiresAt: &exp}, nil
}

func (f *fakeAgentPay) Settle(_ context.Context, in agentpay.SettlePaymentOrderInput) (agentpay.SettlementResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.settles++
	if f.recorded != nil && !f.recorded(in.PaymentOrderID) {
		return agentpay.SettlementResult{}, fmt.Errorf("settled %s before the control plane recorded it", in.PaymentOrderID)
	}
	if f.pending {
		return agentpay.SettlementResult{State: agentpay.SettlementPending, PaymentOrderID: in.PaymentOrderID, PaymentStatus: "SETTLING",
			CollectionStatus: "UNKNOWN", RetryAfterSeconds: 2}, nil
	}
	return f.confirmed(in.PaymentOrderID), nil
}

func (f *fakeAgentPay) confirmed(id string) agentpay.SettlementResult {
	return agentpay.SettlementResult{State: agentpay.SettlementConfirmed, PaymentOrderID: id, PaymentStatus: "PAID",
		CollectionStatus: "CONFIRMED", TransactionHash: "0xabc", PaymentResponse: payResp}
}

func (f *fakeAgentPay) LoadConfirmedSettlement(_ context.Context, id string) (agentpay.SettlementResult, error) {
	return f.confirmed(id), nil
}

func (f *fakeAgentPay) order(id string) *fakeOrder {
	for _, o := range f.orders {
		if o.id == id {
			return o
		}
	}
	return nil
}

func (f *fakeAgentPay) StartFulfillment(_ context.Context, in agentpay.StartFulfillmentInput) (agentpay.FulfillmentStartResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	o := f.order(in.PaymentOrderID)
	if o == nil {
		return agentpay.FulfillmentStartResult{}, errors.New("no such order")
	}
	if o.state == "SUCCEEDED" {
		return agentpay.FulfillmentStartResult{PaymentOrderID: o.id, PaymentIdentifier: o.payment, InvocationID: o.id,
			Status: "SUCCEEDED", Reused: true, ResultHash: o.resultHash}, nil
	}
	o.leaseVersion++
	o.lease = fmt.Sprintf("lease_%d", o.leaseVersion)
	o.state = "RUNNING"
	return agentpay.FulfillmentStartResult{PaymentOrderID: o.id, PaymentIdentifier: o.payment, InvocationID: o.id, Status: "RUNNING",
		LeaseToken: o.lease, LeaseExpiresAt: time.Now().Add(time.Minute), AttemptCount: int(o.leaseVersion), LeaseVersion: o.leaseVersion}, nil
}

func (f *fakeAgentPay) CompleteDigestFulfillment(_ context.Context, in agentpay.CompleteDigestFulfillmentInput) (agentpay.CompletedDigestFulfillment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completes++
	o := f.order(in.PaymentOrderID)
	if o == nil || in.LeaseToken != o.lease {
		return agentpay.CompletedDigestFulfillment{}, errors.New("no such lease")
	}
	o.state, o.resultHash = "SUCCEEDED", in.ResultHash
	return agentpay.CompletedDigestFulfillment{PaymentOrderID: o.id, Status: "SUCCEEDED", ResultHash: in.ResultHash, FinishedAt: time.Now()}, nil
}

func (f *fakeAgentPay) RenewFulfillmentLease(_ context.Context, in agentpay.RenewFulfillmentLeaseInput) (agentpay.RenewedFulfillmentLease, error) {
	return agentpay.RenewedFulfillmentLease{PaymentOrderID: in.PaymentOrderID, Status: "RUNNING", LeaseToken: in.LeaseToken,
		LeaseExpiresAt: time.Now().Add(time.Minute), LeaseVersion: in.LeaseVersion}, nil
}

func (f *fakeAgentPay) FailFulfillment(_ context.Context, in agentpay.FailFulfillmentInput) (agentpay.FailedFulfillment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fails = append(f.fails, in)
	if o := f.order(in.PaymentOrderID); o != nil {
		o.state = "FAILED"
		if in.Retryable {
			o.state = "RETRYABLE"
		}
	}
	return agentpay.FailedFulfillment{PaymentOrderID: in.PaymentOrderID, Status: "FAILED"}, nil
}

func (f *fakeAgentPay) count() (prepares, settles, completes, fails int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.prepares, f.settles, f.completes, len(f.fails)
}

// paidRig is a rig whose payer is AgentPay (fake), with results on disk.
type paidRig struct {
	*rig
	ap    *fakeAgentPay
	calls *int // gateway calls
}

func newPaidRig(t *testing.T, handle func(w http.ResponseWriter, r *http.Request)) *paidRig {
	t.Helper()
	ap := newFakeAgentPay()
	var mu sync.Mutex
	calls := 0
	counted := func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		mu.Unlock()
		handle(w, r)
	}
	r := newRigPaying(t, counted, func(r *rig, control *Control, log *slog.Logger) Payer {
		results, err := NewResults(t.TempDir(), time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		ap.recorded = func(id string) bool {
			r.control.mu.Lock()
			defer r.control.mu.Unlock()
			_, ok := r.control.orders[id]
			return ok
		}
		return newAgentPay(backend{configs: ap, quotes: ap, orders: ap, fulfillment: ap}, control, results, log)
	}, nil)
	return &paidRig{rig: r, ap: ap, calls: &calls}
}

// payment is a signed payment, and the quote it is for.
type payment struct{ signature, quoteID string }

// pay sends body with p (none: the zero payment), as an x402 client does:
// the signature and the quote's id.
func (r *paidRig) pay(t *testing.T, body string, p payment) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, r.proxy.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if p.signature != "" {
		req.Header.Set(agentpay.PaymentSignatureHeader, p.signature)
		req.Header.Set(agentpay.QuoteIDHeader, p.quoteID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// quote asks for body's 402 and returns its payment terms.
func (r *paidRig) quote(t *testing.T, body string) types.PaymentRequirements {
	t.Helper()
	resp := r.pay(t, body, payment{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusPaymentRequired {
		t.Fatalf("quote: %d", resp.StatusCode)
	}
	raw, err := base64.StdEncoding.DecodeString(resp.Header.Get(agentpay.PaymentRequiredHeader))
	if err != nil {
		t.Fatal(err)
	}
	var pr types.PaymentRequired
	if err := json.Unmarshal(raw, &pr); err != nil || len(pr.Accepts) != 1 {
		t.Fatalf("PAYMENT-REQUIRED %s: %v", raw, err)
	}
	return pr.Accepts[0]
}

// sign is a payment of terms (AgentPay checks the signature; the fake
// does not).
func sign(t *testing.T, terms types.PaymentRequirements, nonce string) payment {
	t.Helper()
	raw, err := json.Marshal(types.PaymentPayload{X402Version: 2, Accepted: terms, Payload: map[string]any{"signature": "0x" + nonce}})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := terms.Extra[agentpay.QuoteIDExtraKey].(string)
	return payment{signature: base64.StdEncoding.EncodeToString(raw), quoteID: id}
}

func (r *paidRig) gatewayCalls() int {
	return *r.calls
}

func sum(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// A JSON request: 402 with the quote's amount, then paid: the order is
// recorded before settlement, claimed, answered, its hash submitted, its
// result reported; the same payment again gets the kept answer, once
// answered.
func TestAgentPayJSON(t *testing.T) {
	r := newPaidRig(t, jsonAnswer)
	terms := r.quote(t, chatBody)
	// As NewQuote: the forwarded body's bytes (aci_verified added) plus the
	// template's 256 at 165 nanodollars, 100 output tokens at 660, in
	// 1000-nanodollar units, up.
	c, err := ParseChat([]byte(chatBody), 1024)
	if err != nil || c.Verify(true) != nil {
		t.Fatal(err)
	}
	wantUnits := ((int64(len(c.Body))+256)*165 + 100*660 + 999) / 1000
	if terms.Amount != strconv.FormatInt(wantUnits, 10) || terms.Network != "eip155:968" || terms.Asset != payAsset {
		t.Fatalf("terms %+v, want amount %d", terms, wantUnits)
	}
	if p, s, _, _ := r.ap.count(); p != 0 || s != 0 || r.gatewayCalls() != 0 {
		t.Fatalf("a quote prepared %d, settled %d, called the gateway %d times", p, s, r.gatewayCalls())
	}

	paid := sign(t, terms, "01")
	resp := r.pay(t, chatBody, paid)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"id":"req_json"`) ||
		resp.Header.Get(agentpay.PaymentResponseHeader) != payResp || resp.Header.Get("X-Receipt-Id") != "rcpt-00aa" {
		t.Fatalf("%d %v %s", resp.StatusCode, resp.Header, body)
	}
	o := r.control.order("ord_1")
	if o.PaidUnits != wantUnits || o.ChainID != 968 || o.AssetAddress != payAsset || o.Model != "openai/gpt-oss-120b" || o.Stream {
		t.Fatalf("order %+v", o)
	}
	if got := r.control.result(t, "ord_1"); got.Result != "ok" || got.GatewayRequestID != "req_json" {
		t.Fatalf("reported %+v", got)
	}
	if ord := r.ap.order("ord_1"); ord.state != "SUCCEEDED" || ord.resultHash != sum(body) {
		t.Fatalf("AgentPay has %+v, the answer's hash is %s", ord, sum(body))
	}

	// The same payment again: the kept answer, no second call.
	resp = r.pay(t, chatBody, paid)
	again, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(again) != string(body) || resp.Header.Get(agentpay.PaymentResponseHeader) != payResp {
		t.Fatalf("replay %d %s", resp.StatusCode, again)
	}
	if r.gatewayCalls() != 1 {
		t.Fatalf("gateway called %d times", r.gatewayCalls())
	}
}

func TestAgentPayJSONWithoutReply(t *testing.T) {
	const request = `{"model":"pearl/glm-5.3","messages":[{"role":"user","content":"你可以做什么"}],"max_completion_tokens":1024}`
	r := newPaidRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"req_only_reasoning","choices":[{"finish_reason":"length","message":{"content":null,"reasoning_content":"unfinished reasoning"}}],"usage":{"prompt_tokens":9,"completion_tokens":1024}}`)
	})
	paid := sign(t, r.quote(t, request), "01")
	for _, attempt := range []string{"initial request", "replay"} {
		resp := r.pay(t, request, paid)
		body := readPaidBody(t, resp)
		if resp.StatusCode != http.StatusBadGateway || resp.Header.Get(agentpay.PaymentResponseHeader) != payResp ||
			!strings.Contains(body, `"type":"upstream_error"`) || !strings.Contains(body, emptyReplyMessage) || strings.Contains(body, "unfinished reasoning") {
			t.Fatalf("%s: %d %v %s", attempt, resp.StatusCode, resp.Header, body)
		}
	}
	if got := r.control.result(t, "ord_1"); got != (Result{GatewayRequestID: "req_only_reasoning", Result: "error", HTTPStatus: http.StatusBadGateway}) {
		t.Fatalf("reported %+v", got)
	}
	if r.gatewayCalls() != 1 {
		t.Fatalf("gateway called %d times", r.gatewayCalls())
	}
}

func TestAgentPayJSONWithRefusal(t *testing.T) {
	const reply = `{"id":"req_refusal","choices":[{"message":{"content":null,"refusal":"I cannot help with that."}}]}`
	r := newPaidRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, reply)
	})
	resp := r.pay(t, chatBody, sign(t, r.quote(t, chatBody), "01"))
	if body := readPaidBody(t, resp); resp.StatusCode != http.StatusOK || body != reply {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	if got := r.control.result(t, "ord_1"); got != (Result{GatewayRequestID: "req_refusal", Result: "ok", HTTPStatus: http.StatusOK}) {
		t.Fatalf("reported %+v", got)
	}
}

func readPaidBody(t *testing.T, resp *http.Response) string {
	t.Helper()
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// sseAnswer streams two events and [DONE], the [DONE] split across writes.
func sseAnswer(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Receipt-Id", "rcpt-00bb")
	fl := w.(http.Flusher)
	for _, part := range []string{
		`data: {"id":"req_sse","choices":[{"delta":{"content":"he"}}]}` + "\n\n",
		`data: {"id":"req_sse","choices":[{"delta":{"content":"llo"}}],"usage":{"prompt_tokens":9,"completion_tokens":2}}` + "\n\ndata: [DO",
		"NE]\n\n",
	} {
		io.WriteString(w, part)
		fl.Flush()
		time.Sleep(5 * time.Millisecond)
	}
}

// A stream: its events as they come, one [DONE], at the end; the hash
// AgentPay gets is of the stream as served; the same payment again gets
// the same stream. (The SDK sends the headers before the gateway answers,
// so the stream has no X-Receipt-Id.)
func TestAgentPayStream(t *testing.T) {
	r := newPaidRig(t, sseAnswer)
	payment := sign(t, r.quote(t, streamBody), "02")
	resp := r.pay(t, streamBody, payment)
	if resp.StatusCode != 200 || resp.Header.Get(agentpay.PaymentResponseHeader) != payResp ||
		!strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("%d %v", resp.StatusCode, resp.Header)
	}
	stream := readPaidBody(t, resp)
	if strings.Count(stream, "[DONE]") != 1 || !strings.HasSuffix(stream, "data: [DONE]\n\n") ||
		!strings.Contains(stream, `"content":"he"`) || !strings.Contains(stream, `"content":"llo"`) {
		t.Fatalf("stream %q", stream)
	}
	if got := r.control.result(t, "ord_1"); got.Result != "ok" || got.GatewayRequestID != "req_sse" {
		t.Fatalf("reported %+v", got)
	}
	if ord := r.ap.order("ord_1"); ord.state != "SUCCEEDED" || ord.resultHash != sum([]byte(stream)) {
		t.Fatalf("AgentPay has %+v, the stream's hash is %s", ord, sum([]byte(stream)))
	}
	if !r.control.order("ord_1").Stream {
		t.Fatal("order not marked as a stream")
	}
	resp = r.pay(t, streamBody, payment)
	if again := readPaidBody(t, resp); resp.StatusCode != 200 || again != stream {
		t.Fatalf("replay %d %q", resp.StatusCode, again)
	}
	if r.gatewayCalls() != 1 {
		t.Fatalf("gateway called %d times", r.gatewayCalls())
	}
}

func TestAgentPayStreamWithoutReply(t *testing.T) {
	r := newPaidRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"id":"req_only_reasoning","choices":[{"delta":{"reasoning_content":"unfinished reasoning"}}]}`+"\n\n")
		io.WriteString(w, `data: {"id":"req_only_reasoning","choices":[{"delta":{"content":" "},"finish_reason":"length"}]}`+"\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	})
	resp := r.pay(t, streamBody, sign(t, r.quote(t, streamBody), "02"))
	if body := readPaidBody(t, resp); resp.StatusCode != http.StatusOK || strings.Contains(body, "[DONE]") || !strings.HasSuffix(body, string(emptyReplyEvent)) {
		t.Fatalf("%d %q", resp.StatusCode, body)
	}
	if got := r.control.result(t, "ord_1"); got != (Result{GatewayRequestID: "req_only_reasoning", Result: "error", HTTPStatus: http.StatusOK}) {
		t.Fatalf("reported %+v", got)
	}
}

// A stream the gateway breaks off ends with an error event, not [DONE],
// and is reported interrupted (charged by usage).
func TestAgentPayStreamCut(t *testing.T) {
	r := newPaidRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"id":"req_cut","choices":[{"delta":{"content":"he"}}]}`+"\n\n")
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	})
	resp := r.pay(t, streamBody, sign(t, r.quote(t, streamBody), "03"))
	stream := readPaidBody(t, resp)
	if resp.StatusCode != 200 || strings.Contains(stream, "[DONE]") || !strings.Contains(stream, `"content":"he"`) ||
		!strings.HasSuffix(stream, string(cutShort)) {
		t.Fatalf("%d %q", resp.StatusCode, stream)
	}
	if got := r.control.result(t, "ord_1"); got.Result != "interrupted" || got.GatewayRequestID != "req_cut" {
		t.Fatalf("reported %+v", got)
	}
}

// A stream the provider SDK will not keep (past its result limit, as when
// its lease is lost) stopped on our side: reported error, refunded in full,
// not interrupted (charged).
func TestAgentPayStreamNotKept(t *testing.T) {
	r := newPaidRig(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		event := `data: {"id":"req_big","choices":[{"delta":{"content":"` + strings.Repeat("x", 64<<10) + `"}}]}` + "\n\n"
		for i := 0; i < 160 && req.Context().Err() == nil; i++ { // 10 MB, past the 8 MB limit
			if _, err := io.WriteString(w, event); err != nil {
				return
			}
			w.(http.Flusher).Flush()
		}
		io.WriteString(w, "data: [DONE]\n\n")
	})
	resp := r.pay(t, streamBody, sign(t, r.quote(t, streamBody), "04"))
	stream := readPaidBody(t, resp)
	if resp.StatusCode != 200 || strings.Contains(stream, "[DONE]") {
		t.Fatalf("%d, ends %q", resp.StatusCode, stream[max(0, len(stream)-200):])
	}
	if got := r.control.result(t, "ord_1"); got.Result != "error" || got.GatewayRequestID != "req_big" {
		t.Fatalf("reported %+v", got)
	}
}

// A streamed request the gateway refuses: the stream (begun) ends with the
// gateway's error as an event, no [DONE]; reported an error (refunded in
// full).
func TestAgentPayStreamGatewayError(t *testing.T) {
	r := newPaidRig(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"message":"busy"}}`)
	})
	resp := r.pay(t, streamBody, sign(t, r.quote(t, streamBody), "04"))
	if body := readPaidBody(t, resp); resp.StatusCode != 200 || body != "data: {\"error\":{\"message\":\"busy\"}}\n\n" {
		t.Fatalf("%d %q", resp.StatusCode, body)
	}
	if got := r.control.result(t, "ord_1"); got.Result != "error" || got.HTTPStatus != 429 {
		t.Fatalf("reported %+v", got)
	}
}

// A payment signed for another amount than the request costs now: 409,
// and AgentPay is not asked to prepare or settle anything.
func TestAgentPayPriceChanged(t *testing.T) {
	r := newPaidRig(t, jsonAnswer)
	terms := r.quote(t, chatBody)
	terms.Amount = "1"
	resp := r.pay(t, chatBody, sign(t, terms, "05"))
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), "price_changed") {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	// Not an EVM chain.
	terms = r.quote(t, chatBody)
	terms.Network = "solana:mainnet"
	resp = r.pay(t, chatBody, sign(t, terms, "06"))
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("other network: %d", resp.StatusCode)
	}
	if p, s, _, _ := r.ap.count(); p != 0 || s != 0 || r.gatewayCalls() != 0 {
		t.Fatalf("prepared %d, settled %d, gateway %d", p, s, r.gatewayCalls())
	}
}

// The control plane down when the order is to be recorded: 503, the
// payment is not settled; sent again once it is back, it is.
func TestAgentPayOrderNotRecorded(t *testing.T) {
	r := newPaidRig(t, jsonAnswer)
	payment := sign(t, r.quote(t, chatBody), "07")
	r.control.mu.Lock()
	r.control.noOrders = true
	r.control.mu.Unlock()
	resp := r.pay(t, chatBody, payment)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	// AgentPay's code as AgentPay names it (its payers act on them).
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" ||
		!strings.Contains(string(body), `"code":"AGENTPAY_UNAVAILABLE"`) {
		t.Fatalf("%d %v %s", resp.StatusCode, resp.Header, body)
	}
	if _, s, _, _ := r.ap.count(); s != 0 || r.gatewayCalls() != 0 {
		t.Fatalf("settled %d, gateway %d", s, r.gatewayCalls())
	}
	r.control.mu.Lock()
	r.control.noOrders = false
	r.control.mu.Unlock()
	resp = r.pay(t, chatBody, payment)
	resp.Body.Close()
	if resp.StatusCode != 200 || r.gatewayCalls() != 1 {
		t.Fatalf("again: %d, gateway %d", resp.StatusCode, r.gatewayCalls())
	}
}

// The control plane refuses the order for good (4xx): the payment is not
// settled, and the client is told not to send it again.
func TestAgentPayOrderRefused(t *testing.T) {
	r := newPaidRig(t, jsonAnswer)
	payment := sign(t, r.quote(t, chatBody), "08")
	r.control.mu.Lock()
	r.control.refuseOrders = true
	r.control.mu.Unlock()
	resp := r.pay(t, chatBody, payment)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || resp.Header.Get("Retry-After") != "" ||
		!strings.Contains(string(body), `"code":"order_refused"`) || !strings.Contains(string(body), `"retryable":false`) {
		t.Fatalf("%d %v %s", resp.StatusCode, resp.Header, body)
	}
	if _, s, _, _ := r.ap.count(); s != 0 || r.gatewayCalls() != 0 {
		t.Fatalf("settled %d, gateway %d", s, r.gatewayCalls())
	}
}

// A payment still settling: 202, nothing answered; sent again once
// AgentPay has it (PAID, no settlement lease), it is answered.
func TestAgentPayPending(t *testing.T) {
	r := newPaidRig(t, jsonAnswer)
	payment := sign(t, r.quote(t, chatBody), "08")
	r.ap.mu.Lock()
	r.ap.pending = true
	r.ap.mu.Unlock()
	resp := r.pay(t, chatBody, payment)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || resp.Header.Get("Retry-After") != "2" || !strings.Contains(string(body), "ord_1") {
		t.Fatalf("%d %v %s", resp.StatusCode, resp.Header, body)
	}
	if r.gatewayCalls() != 0 {
		t.Fatal("answered before the payment was confirmed")
	}
	r.ap.mu.Lock()
	r.ap.pending = false
	r.ap.mu.Unlock()
	resp = r.pay(t, chatBody, payment)
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), "req_json") || resp.Header.Get(agentpay.PaymentResponseHeader) != payResp {
		t.Fatalf("again: %d %s", resp.StatusCode, body)
	}
}

// An order the control plane will not let start (answered, or refunded in
// full, before): 409, the gateway is not called, and AgentPay is told the
// fulfilment failed for good. While the control plane cannot be asked:
// 503, retryable, and the same payment sent again is answered.
func TestAgentPayClaimRefused(t *testing.T) {
	r := newPaidRig(t, jsonAnswer)
	r.control.mu.Lock()
	r.control.started["ord_1"] = true
	r.control.mu.Unlock()
	resp := r.pay(t, chatBody, sign(t, r.quote(t, chatBody), "09"))
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(body), "order_closed") {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	r.ap.mu.Lock()
	fails := r.ap.fails
	r.ap.mu.Unlock()
	if len(fails) != 1 || fails[0].Retryable || fails[0].FailureCode != "ORDER_CLOSED" || r.gatewayCalls() != 0 {
		t.Fatalf("fails %+v, gateway %d", fails, r.gatewayCalls())
	}

	r = newPaidRig(t, jsonAnswer)
	r.control.mu.Lock()
	r.control.down = true
	r.control.mu.Unlock()
	payment := sign(t, r.quote(t, chatBody), "0a")
	resp = r.pay(t, chatBody, payment)
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("down: %d", resp.StatusCode)
	}
	r.ap.mu.Lock()
	fails = r.ap.fails
	r.ap.mu.Unlock()
	if len(fails) != 1 || !fails[0].Retryable || fails[0].FailureCode != "ORDER_NOT_STARTED" {
		t.Fatalf("fails %+v", fails)
	}
	r.control.mu.Lock()
	r.control.down = false
	r.control.mu.Unlock()
	resp = r.pay(t, chatBody, payment)
	resp.Body.Close()
	if resp.StatusCode != 200 || r.gatewayCalls() != 1 {
		t.Fatalf("again: %d, gateway %d", resp.StatusCode, r.gatewayCalls())
	}

	// A stream (begun before the claim): it ends with the error as an event.
	r = newPaidRig(t, sseAnswer)
	r.control.mu.Lock()
	r.control.started["ord_1"] = true
	r.control.mu.Unlock()
	resp = r.pay(t, streamBody, sign(t, r.quote(t, streamBody), "0b"))
	if body := readPaidBody(t, resp); resp.StatusCode != 200 || !strings.HasPrefix(body, "data: ") ||
		!strings.Contains(body, `"code":"order_closed"`) || strings.Contains(body, "[DONE]") || r.gatewayCalls() != 0 {
		t.Fatalf("stream: %d %q, gateway %d", resp.StatusCode, body, r.gatewayCalls())
	}
}

// max_tokens above X402_MAX_OUTPUT_TOKENS, though under the model's own
// limit, is refused before any payment; one left out is bounded by it.
func TestOutputCap(t *testing.T) {
	r := newRigPaying(t, jsonAnswer, func(r *rig, _ *Control, _ *slog.Logger) Payer { return r.payer },
		func(c *Config) { c.MaxOutputTokens = 2000 })
	resp := r.post(t, `{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"max_tokens":3000}`)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 400 || !strings.Contains(string(body), "limit of 2000") {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	resp = r.post(t, `{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}],"max_tokens":2000}`)
	resp.Body.Close()
	if q := r.payer.quote(t, 0); q.OutputMax != 2000 {
		t.Fatalf("output max %d", q.OutputMax)
	}
}

// The context holds the quote's input bound (bytes + 256) and max_tokens:
// above what is left is refused before any payment, one left out is
// lowered to it, and a body that leaves nothing is refused.
func TestContextBudget(t *testing.T) {
	anyBound := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"req_ctx","choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":9,"completion_tokens":1}}`)
	}
	r := newRigPaying(t, anyBound, func(r *rig, _ *Control, _ *slog.Logger) Payer { return r.payer }, nil)
	ask := func(body string) (int, string) {
		resp := r.post(t, body)
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp.StatusCode, string(b)
	}
	small := `{"model":"test/small-context","messages":[{"role":"user","content":"hi"}]`
	if code, body := ask(small + `,"max_tokens":1000}`); code != 400 || !strings.Contains(body, "limit of") {
		t.Fatalf("above what is left: %d %s", code, body)
	}
	if code, body := ask(small + `}`); code != 200 {
		t.Fatalf("unbounded: %d %s", code, body)
	}
	q := r.payer.quote(t, 0)
	if q.OutputMax >= 1024 || q.OutputMax < 900 || q.InputMax+q.OutputMax > 1300 {
		t.Fatalf("input %d + output %d in a context of 1300", q.InputMax, q.OutputMax)
	}
	long := `{"model":"test/small-context","messages":[{"role":"user","content":"` + strings.Repeat("a", 1100) + `"}]}`
	if code, body := ask(long); code != 400 || !strings.Contains(body, "too long") {
		t.Fatalf("too long: %d %s", code, body)
	}
	if n := len(r.payer.quotes); n != 1 {
		t.Fatalf("%d quotes", n)
	}
}
