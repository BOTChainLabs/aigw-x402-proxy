package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"
)

// Payer takes the payment for a quoted request, through AgentPay (the
// provider SDK; AgentPay). It answers the client itself when the request is
// not paid for yet (402 with the quote, 202 while the payment is pending,
// an error); once the payment is confirmed it calls fulfil, with the
// payment order, and keeps the answer for replay. Before AgentPay settles a
// payment, it records the order with the control plane
// (Control.CreateOrder, Quote.Order), and settles only if that succeeded.
type Payer interface {
	Serve(w http.ResponseWriter, r *http.Request, q *Quote, fulfil Fulfil)
}

// Fulfil serves a paid request on w and returns what came of it. ctx
// bounds the work: the payer's, which may outlast the client's request.
type Fulfil func(ctx context.Context, w http.ResponseWriter, orderID string) Outcome

// Server is the proxy's HTTP API: POST /v1/chat/completions, paid per
// request, the payer's order query, and the gateway's public reads.
type Server struct {
	cfg      *Config
	control  *Control
	gateway  *Gateway
	receipts *receipts
	pay      Payer // nil: payments are not configured (503)
	log      *slog.Logger
	// bg outlives requests: result reports go on after the answer.
	bg context.Context
}

func NewServer(bg context.Context, cfg *Config, control *Control, gateway *Gateway, pay Payer, log *slog.Logger) *Server {
	return &Server{cfg: cfg, control: control, gateway: gateway, pay: pay, log: log, bg: bg,
		receipts: &receipts{ttl: time.Hour, ids: map[string]handed{}, now: time.Now}}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("POST /v1/chat/completions", s.chat)
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) { s.gateway.Pass(w, r, "/v1/models") })
	mux.HandleFunc("GET /v1/aci/attestation", func(w http.ResponseWriter, r *http.Request) { s.gateway.Pass(w, r, "/v1/aci/attestation") })
	mux.HandleFunc("GET /v1/aci/sessions", func(w http.ResponseWriter, r *http.Request) { s.gateway.Pass(w, r, "/v1/aci/sessions") })
	mux.HandleFunc("GET /v1/aci/sessions/{id}", s.session)
	mux.HandleFunc("GET /v1/aci/receipts/{id}", s.receipt)
	mux.HandleFunc("GET /v1/x402/orders/{id}", s.order)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "Pay-per-request calls serve POST /v1/chat/completions only")
	})
	return mux
}

// chat sells one chat completion: check, quote, pay, forward, report.
func (s *Server) chat(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.cfg.MaxBody))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "The request body is too large")
		return
	case err != nil:
		writeError(w, http.StatusBadRequest, "invalid_request_error", "The request body could not be read")
		return
	}
	c, err := ParseChat(body, s.cfg.DefaultMaxTokens)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	// Prices and limits as the gateway has them: a model it does not serve
	// is not found.
	m, err := s.control.Model(r.Context(), c.Model)
	if errors.Is(err, ErrModelNotFound) {
		writeError(w, http.StatusNotFound, "invalid_request_error", "Model not found")
		return
	}
	if err != nil {
		s.log.Error("x402: read the model's prices", "model", c.Model, "err", err)
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "Pricing is unavailable; nothing was charged")
		return
	}
	// Before the bounds: the body grows by the bound's field name and by
	// aci_verified, and the quote's input bound is the body sent.
	if err := c.UseParam(m.MaxTokensParam); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "The request body could not be re-encoded")
		return
	}
	if err := c.Verify(m.IsTEE()); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	// The answer must fit the SDK's result limit (8 MB, a stream's events
	// included), so the output is bounded below the model's own limit too;
	// and the context must hold the quote's input bound with it. Fit only
	// lowers max_tokens, so the body (and the bound) does not grow after.
	limit := s.cfg.MaxOutputTokens
	if m.MaxOutputLength > 0 && m.MaxOutputLength < limit {
		limit = m.MaxOutputLength
	}
	if m.ContextLength > 0 {
		left := m.ContextLength - (int64(len(c.Body)) + templateTokens)
		if left < 1 {
			writeError(w, http.StatusBadRequest, "invalid_request_error", fmt.Sprintf(
				"The request is too long for this model's context of %d tokens (its bytes, plus 256, are counted as tokens)", m.ContextLength))
			return
		}
		limit = min(limit, left)
	}
	if err := c.Fit(limit); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	q, err := NewQuote(c, m)
	if err != nil {
		s.log.Error("x402: quote", "model", c.Model, "err", err)
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "Pricing is unavailable; nothing was charged")
		return
	}
	if s.pay == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "Payments are not configured")
		return
	}
	// The SDK binds the payment to the request as the client sent it.
	r.Body = io.NopCloser(bytes.NewReader(body))
	s.pay.Serve(w, r, q, func(ctx context.Context, w http.ResponseWriter, orderID string) Outcome {
		return s.fulfil(ctx, w, c, orderID)
	})
}

// fulfil runs a paid request through the gateway and reports its outcome.
// It first claims the order with the control plane, which lets each order be
// answered once, and never one it has already refunded in full: a client
// that resends the payment later must not be answered for free.
func (s *Server) fulfil(ctx context.Context, w http.ResponseWriter, c *Chat, orderID string) Outcome {
	if err := s.control.StartOrder(ctx, orderID); err != nil {
		if errors.Is(err, errFinal) {
			s.log.Warn("x402: order not answered: claimed, answered or settled before", "order", orderID, "err", err)
			writeError(w, http.StatusConflict, "invalid_request_error",
				"This payment's order is closed: it was answered, or refunded in full. For a new answer, send the request again without this payment, for a new quote")
			return Outcome{Status: http.StatusConflict, Refused: true}
		}
		// Not claimed: the same payment can be sent again.
		s.log.Error("x402: claim the order", "order", orderID, "err", err)
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "The request could not be started; send it again with the same payment")
		return Outcome{Status: http.StatusServiceUnavailable, Refused: true}
	}
	start := time.Now()
	out := s.gateway.Chat(ctx, w, c.Body, c.Stream)
	if out.Truncated && !c.Stream && out.Result == "ok" {
		// A JSON answer over the result limit can be neither kept nor
		// served (the SDK refuses it): the client gets none, so it is not
		// charged. MaxOutputTokens keeps answers well under the limit.
		out.Result = "error"
	}
	if out.ReceiptID != "" {
		s.receipts.remember(out.ReceiptID, out.GatewayID)
	}
	s.log.Info("x402: answered", "order", orderID, "model", c.Model, "stream", c.Stream, "status", out.Status,
		"result", out.Result, "request", out.GatewayID, "truncated", out.Truncated, "ms", time.Since(start).Milliseconds())
	status := out.Status
	if status < 100 || status > 599 {
		status = 499
	}
	s.control.Report(s.bg, orderID, Result{GatewayRequestID: validID(out.GatewayID), Result: out.Result, HTTPStatus: status})
	return out
}

// validID passes on a gateway request id the control plane accepts, and
// drops anything else (it would refuse the whole report).
func validID(id string) string {
	if id == "" || len(id) > 128 {
		return ""
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-') {
			return ""
		}
	}
	return id
}

func (s *Server) session(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if validID(id) == "" {
		writeError(w, http.StatusNotFound, "not_found", "Session not found")
		return
	}
	s.gateway.Pass(w, r, "/v1/aci/sessions/"+id)
}

// receipt serves the gateway's receipt of a call this proxy made: the
// gateway gives it only to the caller's API key, the x402 one. The id is the
// receipt's (X-Receipt-Id) or the answer's own ("id", req_…): a stream
// carries no X-Receipt-Id, as the SDK sends its headers before the gateway
// answers. Receipt ids are 96 random bits, answer ids 128, and only the
// payer got theirs, so knowing one is the proof of being its payer; ids
// this proxy did not hand out are not found.
func (s *Server) receipt(w http.ResponseWriter, r *http.Request) {
	id, ok := s.receipts.lookup(validID(r.PathValue("id")))
	if !ok {
		writeError(w, http.StatusNotFound, "not_found", "Receipt not found")
		return
	}
	s.gateway.get(w, r, "/v1/aci/receipts/"+id, true)
}

// order answers a payer's order query: what was signed, charged and
// refunded, and the refund's progress. The id is AgentPay's order id, which
// the payer gets in PAYMENT-RESPONSE (and in the 202 while the payment
// settles): a random UUID (ord_ and 32 hex digits) that only the payer,
// AgentPay and we see, so knowing it is the proof of being the payer, as
// with receipts. Nothing in the answer is secret from the payer.
func (s *Server) order(w http.ResponseWriter, r *http.Request) {
	id := validID(r.PathValue("id"))
	if id == "" {
		writeError(w, http.StatusNotFound, "not_found", "Order not found")
		return
	}
	o, err := s.control.GetOrder(r.Context(), id)
	switch {
	case errors.Is(err, ErrOrderNotFound):
		writeError(w, http.StatusNotFound, "not_found", "Order not found")
		return
	case err != nil:
		s.log.Warn("x402: read an order for its query", "order", id, "err", err)
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "The order could not be read; try again later")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	json.NewEncoder(w).Encode(o)
}

// receipts are the receipts of the calls this proxy made, by receipt id and
// by answer id, kept as long as the gateway keeps the receipts (an hour).
// Lost on a restart: the receipts of earlier calls are then not served.
type receipts struct {
	mu  sync.Mutex
	ttl time.Duration
	ids map[string]handed
	now func() time.Time
	// adds counts ids remembered, to sweep the expired every 1024.
	adds int
}

// handed is a receipt id handed out, and when.
type handed struct {
	receipt string
	at      time.Time
}

// remember keeps a call's receipt id, under itself and under the answer's
// id (none: "").
func (rc *receipts) remember(receiptID, answerID string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	now := rc.now()
	rc.ids[receiptID] = handed{receiptID, now}
	if answerID != "" {
		rc.ids[answerID] = handed{receiptID, now}
	}
	// Swept as it goes: about an hour's calls are kept.
	if rc.adds++; rc.adds%1024 == 0 {
		for k, h := range rc.ids {
			if now.Sub(h.at) >= rc.ttl {
				delete(rc.ids, k)
			}
		}
	}
}

// lookup is the receipt id of a receipt or answer id handed out.
func (rc *receipts) lookup(id string) (string, bool) {
	if id == "" {
		return "", false
	}
	rc.mu.Lock()
	defer rc.mu.Unlock()
	h, ok := rc.ids[id]
	if !ok || rc.now().Sub(h.at) >= rc.ttl {
		return "", false
	}
	return h.receipt, true
}
