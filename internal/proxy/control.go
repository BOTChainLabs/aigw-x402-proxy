package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
)

// Control is the control plane, as the proxy calls it with the control
// token: the model prices quotes are made at, and x402 orders.
type Control struct {
	base  *url.URL
	token string
	http  *http.Client
	log   *slog.Logger
	// retryBase and retryMax pace a result report's retries.
	retryBase, retryMax time.Duration
	// reports are the result reports in flight, for Wait.
	reports sync.WaitGroup
}

func NewControl(base *url.URL, token string, log *slog.Logger) *Control {
	return &Control{base: base, token: token, log: log, retryBase: time.Second, retryMax: 30 * time.Second,
		http: &http.Client{Timeout: 10 * time.Second, Transport: direct(),
			// A redirect would carry the control token elsewhere.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

// direct is a transport that ignores HTTP_PROXY and its kind: the token,
// the key and the prompts go only where they are addressed.
func direct() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	return t
}

// StartOrder claims a paid order for its one answer, right before the
// gateway is called. The control plane refuses (409) an order already
// claimed, answered, settled or closed: an order it has refunded in full
// must not be answered after all. Only a nil error lets the gateway be
// called; errors.Is(err, errFinal) means it never will be for this order.
func (c *Control) StartOrder(ctx context.Context, orderID string) error {
	status, err := c.post(ctx, "/x402/orders/"+url.PathEscape(orderID)+"/start", struct{}{})
	if status == http.StatusNotFound || status == http.StatusConflict {
		return fmt.Errorf("%w: %v", errFinal, err)
	}
	return err
}

// ErrModelNotFound: the control plane has no such chat model.
var ErrModelNotFound = errors.New("model not found")

// Model is a model's prices (USD per token, as the control plane writes
// them), limits, and whether it runs only in TEEs.
type Model struct {
	ID               string            `json:"id"`
	ContextLength    int64             `json:"context_length"`
	MaxOutputLength  int64             `json:"max_output_length"`
	OutputModalities []string          `json:"output_modalities"`
	Pricing          map[string]string `json:"pricing"`
	// TEE is the control plane's tee flag; nil, from a control plane that
	// does not send it yet, means a TEE model, as every model was then.
	TEE *bool `json:"tee"`
	// MaxTokensParam is the field the model's upstream takes the output
	// bound in: max_completion_tokens, or empty for max_tokens.
	MaxTokensParam string `json:"max_tokens_param"`
}

// IsTEE reports whether the model runs only in TEEs: its requests then
// carry aci_verified (Chat.Verify).
func (m *Model) IsTEE() bool { return m.TEE == nil || *m.TEE }

// Model returns a chat model, TEE or not: GET /models/{id}, what the
// gateway lists. A model whose output is not text (an
// embedding model, "embeddings"; a decision model, "decisions") is not
// found: the control plane records orders only for chat models, so its
// payment could not be taken. No output_modalities means text, as in the
// control plane's catalog.
func (c *Control) Model(ctx context.Context, id string) (*Model, error) {
	u := c.base.JoinPath("models").String() + "/" + escapeModel(id)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	var m Model
	status, err := c.do(req, &m)
	if status == http.StatusNotFound || err == nil && len(m.OutputModalities) > 0 && !slices.Contains(m.OutputModalities, "text") {
		return nil, ErrModelNotFound
	}
	if err != nil {
		return nil, err
	}
	if m.ID == "" || m.Pricing["prompt"] == "" || m.Pricing["completion"] == "" {
		return nil, fmt.Errorf("control plane: model %s has no prices", id)
	}
	// A field the proxy does not know: its bound might not reach the
	// upstream, so nothing is sold.
	if m.MaxTokensParam != "" && m.MaxTokensParam != "max_completion_tokens" {
		return nil, fmt.Errorf("control plane: model %s has max_tokens_param %q", id, m.MaxTokensParam)
	}
	return &m, nil
}

// escapeModel escapes each segment of a model id, keeping its slashes: the
// control plane's route takes the rest of the path as the id.
func escapeModel(id string) string {
	parts := strings.Split(id, "/")
	for i, p := range parts {
		parts[i] = url.PathEscape(p)
	}
	return strings.Join(parts, "/")
}

// Order is an x402 order as the control plane records it before the
// payment is settled (POST /x402/orders).
type Order struct {
	PaymentOrderID string `json:"payment_order_id"`
	ChainID        int64  `json:"chain_id"`
	AssetAddress   string `json:"asset_address"`
	PaidUnits      int64  `json:"paid_units"`
	Model          string `json:"model"`
	Stream         bool   `json:"stream"`
	PriceInput     string `json:"price_input"`
	PriceOutput    string `json:"price_output"`
	PriceCacheRead string `json:"price_cache_read,omitempty"`
	InputMax       int64  `json:"input_max"`
	OutputMax      int64  `json:"output_max"`
}

// CreateOrder records an order. Only a nil error lets the payment be
// settled: anything else, and the client pays nothing. errors.Is(err,
// errFinal): the control plane refused the order (a 4xx other than 408 and
// 429), and sending the same payment again gets the same answer.
func (c *Control) CreateOrder(ctx context.Context, o Order) error {
	status, err := c.post(ctx, "/x402/orders", o)
	if final(status) {
		return fmt.Errorf("%w: %v", errFinal, err)
	}
	return err
}

// ErrOrderNotFound: the control plane has no such order.
var ErrOrderNotFound = errors.New("order not found")

// OrderView is an order as its payer sees it (GET /x402/orders/{id}): the
// status (CREATED, PAID, SETTLED, CLOSED or NEEDS_REVIEW), what was signed
// and, once settlement fixes them, what was charged and refunded and the
// usage charged for. Amounts are the asset's base units, decimal strings
// as in the quote. Refund is the refund's progress in Credits, once it has
// one. Only these fields are passed on to the payer.
type OrderView struct {
	PaymentOrderID string       `json:"payment_order_id"`
	Status         string       `json:"status"`
	Model          string       `json:"model"`
	ChainID        int64        `json:"chain_id"`
	AssetAddress   string       `json:"asset_address"`
	Payer          *string      `json:"payer"`
	SettleTxHash   *string      `json:"settle_tx_hash"`
	PaidUnits      string       `json:"paid_units"`
	ChargedUnits   *string      `json:"charged_units"`
	RefundUnits    *string      `json:"refund_units"`
	Usage          *OrderUsage  `json:"usage"`
	Refund         *OrderRefund `json:"refund"`
	CreatedAt      time.Time    `json:"created_at"`
	SettledAt      *time.Time   `json:"settled_at"`
}

// OrderUsage is the usage an order was charged for.
type OrderUsage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	CachedTokens     int64 `json:"cached_tokens"`
}

// OrderRefund is a refund's progress: PENDING, BUILDING, SIGNED, SUBMITTED,
// CONFIRMED or FAILED, and its transaction once signed.
type OrderRefund struct {
	Status string  `json:"status"`
	TxHash *string `json:"tx_hash"`
}

// GetOrder reads an order for its payer's query.
func (c *Control) GetOrder(ctx context.Context, id string) (*OrderView, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base.String()+"/x402/orders/"+url.PathEscape(id), nil)
	if err != nil {
		return nil, err
	}
	var o OrderView
	status, err := c.do(req, &o)
	if status == http.StatusNotFound {
		return nil, ErrOrderNotFound
	}
	if err != nil {
		return nil, err
	}
	if o.PaymentOrderID != id {
		return nil, fmt.Errorf("control plane: asked for order %s, answered %q", id, o.PaymentOrderID)
	}
	return &o, nil
}

// Result is a request's outcome, as the control plane settles it.
type Result struct {
	GatewayRequestID string `json:"gateway_request_id,omitempty"`
	Result           string `json:"result"` // ok, error or interrupted
	HTTPStatus       int    `json:"http_status"`
}

// errFinal is an answer of the control plane no retry changes: an order it
// refused, a result report of an order unknown (404) or settled, or with
// another result (409).
var errFinal = errors.New("final")

// final reports whether a control plane status is final: a 4xx other than
// 408 and 429, which a retry gets again (400 or 401 is a bug or a wrong
// token, which a person fixes).
func final(status int) bool {
	return status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests
}

// reportOnce sends a result once; a final status ends its retries.
func (c *Control) reportOnce(ctx context.Context, orderID string, r Result) error {
	status, err := c.post(ctx, "/x402/orders/"+url.PathEscape(orderID)+"/result", r)
	if final(status) {
		return fmt.Errorf("%w: %v", errFinal, err)
	}
	return err
}

// Report sends a result in the background, retrying with backoff until the
// control plane answers it or ctx ends: the answer has been served, and a
// lost report only delays the settlement, which refunds in full an order
// without a result 15 minutes after its answer began.
func (c *Control) Report(ctx context.Context, orderID string, r Result) {
	c.reports.Add(1)
	go func() {
		defer c.reports.Done()
		wait := c.retryBase
		for tries := 1; ; tries++ {
			err := c.reportOnce(ctx, orderID, r)
			switch {
			case err == nil:
				if tries > 1 {
					c.log.Info("x402: result reported after retrying", "order", orderID, "tries", tries)
				}
				return
			case errors.Is(err, errFinal):
				c.log.Warn("x402: result refused by the control plane", "order", orderID, "result", r.Result, "err", err)
				return
			}
			c.log.Warn("x402: report result, retrying", "order", orderID, "tries", tries, "err", err)
			select {
			case <-ctx.Done():
				c.log.Error("x402: result not reported before shutdown; the order settles without it", "order", orderID, "result", r.Result)
				return
			case <-time.After(wait):
			}
			wait = min(2*wait, c.retryMax)
		}
	}()
}

// Wait waits up to d for the result reports in flight, and reports whether
// they all ended. On shutdown, after the last answer.
func (c *Control) Wait(d time.Duration) bool {
	done := make(chan struct{})
	go func() { c.reports.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(d):
		return false
	}
}

func (c *Control) post(ctx context.Context, path string, body any) (int, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base.String()+path, bytes.NewReader(payload))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	return c.do(req, nil)
}

// do sends req with the control token and reads a 200's JSON into out; it
// returns the status (0 if none came).
func (c *Control) do(req *http.Request, out any) (int, error) {
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("control plane: %s %s: %w", req.Method, req.URL.Path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, fmt.Errorf("control plane: %s %s: %w", req.Method, req.URL.Path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return resp.StatusCode, fmt.Errorf("control plane: %s %s: HTTP %d: %s", req.Method, req.URL.Path, resp.StatusCode, clip(raw, 200))
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return resp.StatusCode, fmt.Errorf("control plane: %s %s: decode: %w", req.Method, req.URL.Path, err)
		}
	}
	return resp.StatusCode, nil
}

func clip(b []byte, n int) string {
	if len(b) > n {
		b = b[:n]
	}
	return strings.ToValidUTF8(string(b), "")
}

// Quote is a request's price: the most it can cost, signed for upfront.
type Quote struct {
	Model    string
	Stream   bool
	InputMax int64 // the body's bytes plus the chat template's
	// OutputMax is the request's max_tokens.
	OutputMax int64
	// Prices per token, in USD, as the control plane gave them.
	PriceInput, PriceOutput, PriceCacheRead string
	// AmountUnits is the amount to sign, in USDT base units (6 decimals).
	AmountUnits int64
}

// templateTokens covers what a chat template adds around the messages.
const templateTokens = 256

// NewQuote prices a request (实施方案 v0.2, 五): input_max = body bytes + 256
// (each token is at least a byte in the upstreams' BPE and SentencePiece
// tokenizers, and the body has JSON keys and quotes besides), output_max =
// max_tokens, amount = ceil((input_max × input price + output_max × output
// price) × 10^6), in integers until the one rounding.
func NewQuote(c *Chat, m *Model) (*Quote, error) {
	q := &Quote{Model: m.ID, Stream: c.Stream, InputMax: int64(len(c.Body)) + templateTokens, OutputMax: c.MaxTokens,
		PriceInput: m.Pricing["prompt"], PriceOutput: m.Pricing["completion"], PriceCacheRead: m.Pricing["input_cache_read"]}
	in, err := nanos(q.PriceInput)
	if err != nil {
		return nil, err
	}
	out, err := nanos(q.PriceOutput)
	if err != nil {
		return nil, err
	}
	if q.PriceCacheRead != "" {
		if _, err := nanos(q.PriceCacheRead); err != nil {
			return nil, err
		}
	}
	// Nanodollars, then base units of 10^-6 USD: 1000 nanodollars each.
	total := new(big.Int).Mul(big.NewInt(q.InputMax), in)
	total.Add(total, new(big.Int).Mul(big.NewInt(q.OutputMax), out))
	units, rem := new(big.Int).QuoRem(total, big.NewInt(1000), new(big.Int))
	if rem.Sign() > 0 {
		units.Add(units, big.NewInt(1))
	}
	if !units.IsInt64() || units.Sign() <= 0 {
		return nil, fmt.Errorf("quote of %s out of range", units)
	}
	q.AmountUnits = units.Int64()
	return q, nil
}

// nanos parses a non-negative USD amount with at most 9 decimals into
// nanodollars.
func nanos(s string) (*big.Int, error) {
	whole, frac, _ := strings.Cut(s, ".")
	if whole == "" || len(frac) > 9 || !digitsOnly(whole) || !digitsOnly(frac) || len(whole) > 12 {
		return nil, fmt.Errorf("price %q is not a USD amount with at most 9 decimals", s)
	}
	n, _ := new(big.Int).SetString(whole+frac+strings.Repeat("0", 9-len(frac)), 10)
	return n, nil
}

func digitsOnly(s string) bool {
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// Order returns the order to record for this quote, once AgentPay has made
// the payment order on chainID and asset.
func (q *Quote) Order(paymentOrderID string, chainID int64, asset string) Order {
	return Order{PaymentOrderID: paymentOrderID, ChainID: chainID, AssetAddress: asset, PaidUnits: q.AmountUnits,
		Model: q.Model, Stream: q.Stream, PriceInput: q.PriceInput, PriceOutput: q.PriceOutput,
		PriceCacheRead: q.PriceCacheRead, InputMax: q.InputMax, OutputMax: q.OutputMax}
}
