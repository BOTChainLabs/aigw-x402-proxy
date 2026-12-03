package proxy

import (
	"bytes"
	"context"
	"errors"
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
// request, and the gateway's public reads.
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
		receipts: &receipts{ttl: time.Hour, ids: map[string]time.Time{}, now: time.Now}}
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
	// Prices and limits as the gateway's TEE-only host has them: a model it
	// does not serve there is not found.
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
	// The answer must fit the SDK's result limit (8 MB, a stream's events
	// included), so the output is bounded below the model's own limit too.
	limit := s.cfg.MaxOutputTokens
	if m.MaxOutputLength > 0 && m.MaxOutputLength < limit {
		limit = m.MaxOutputLength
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
		s.receipts.remember(out.ReceiptID)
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
// gateway gives it only to the caller's API key, the x402 one. Receipt ids
// are 96 random bits and only the payer got theirs, so knowing one is the
// proof of being its payer; ids this proxy did not hand out are not found.
func (s *Server) receipt(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if validID(id) == "" || !s.receipts.known(id) {
		writeError(w, http.StatusNotFound, "not_found", "Receipt not found")
		return
	}
	s.gateway.get(w, r, "/v1/aci/receipts/"+id, true)
}

// receipts are the receipt ids this proxy handed out, kept as long as the
// gateway keeps the receipts (an hour). Lost on a restart: the receipts of
// earlier calls are then not served.
type receipts struct {
	mu  sync.Mutex
	ttl time.Duration
	ids map[string]time.Time
	now func() time.Time
	// adds counts ids remembered, to sweep the expired every 1024.
	adds int
}

func (rc *receipts) remember(id string) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	now := rc.now()
	rc.ids[id] = now
	// Swept as it goes: about an hour's calls are kept.
	if rc.adds++; rc.adds%1024 == 0 {
		for k, at := range rc.ids {
			if now.Sub(at) >= rc.ttl {
				delete(rc.ids, k)
			}
		}
	}
}

func (rc *receipts) known(id string) bool {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	at, ok := rc.ids[id]
	return ok && rc.now().Sub(at) < rc.ttl
}
