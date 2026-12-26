package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	agentpay "github.com/BOTChainLabs/agentpay-provider-go"
)

// AgentPay is the Payer: x402 payments through AgentPay, with the provider
// SDK's per-request quotes and hash-only fulfilment (DIGEST): AgentPay gets
// the answer's SHA-256, never the answer.
//
//   - No PAYMENT-SIGNATURE: the SDK quotes the request with AgentPay at the
//     proxy's price (Quote.AmountUnits) and answers 402.
//   - A payment signed for another amount than the request costs now (the
//     prices changed since its quote): 409, nothing is taken.
//   - Else the SDK prepares AgentPay's order and, before settling it, the
//     proxy records the order with the control plane (recordingOrders): an
//     order the control plane does not have is never paid for. A payment
//     still settling: 202, to send again.
//   - Paid: the SDK leases the fulfilment and runs fulfil (the control
//     plane's claim, then the gateway), keeps the answer in Results,
//     submits its hash, and answers; the same payment sent again gets the
//     kept answer.
type AgentPay struct {
	provider *agentpay.DynamicProvider
	digest   agentpay.DigestFulfillmentOrchestrator
	log      *slog.Logger
}

// NewAgentPay wires the provider SDK to AgentPay at cfg's base URL, with
// results kept in results.
func NewAgentPay(cfg *Config, control *Control, results agentpay.FulfillmentResultStore, log *slog.Logger) (*AgentPay, error) {
	client := &http.Client{Timeout: 30 * time.Second,
		// A redirect would carry the provider API key elsewhere.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	provider, configs, err := agentpay.NewHTTPDynamicProvider(cfg.AgentPayURL, cfg.AgentPayServiceID, cfg.AgentPayKey, client, quotedPrice)
	if err != nil {
		return nil, fmt.Errorf("agentpay provider: %w", err)
	}
	orders, err := agentpay.NewHTTPPaymentOrderClient(cfg.AgentPayURL, cfg.AgentPayKey, client)
	if err != nil {
		return nil, fmt.Errorf("agentpay orders: %w", err)
	}
	bindings, err := agentpay.NewHTTPOrderBindingClient(cfg.AgentPayURL, cfg.AgentPayKey, client)
	if err != nil {
		return nil, fmt.Errorf("agentpay order bindings: %w", err)
	}
	return newAgentPay(backend{configs: configs, quotes: provider.Quotes, orders: orders, fulfillment: orders,
		frozen: agentpay.OrderFrozenSettlementSource{Orders: bindings}}, control, results, log), nil
}

// backend is AgentPay, as the SDK reaches it (tests give a fake).
type backend struct {
	configs     agentpay.RuntimeConfigLoader
	quotes      agentpay.QuoteClient
	orders      orderClient
	fulfillment agentpay.DigestFulfillmentClient
	frozen      agentpay.FrozenSettlementSource
}

// orderClient prepares and settles orders, and reads a payment settled by
// an earlier attempt (the orchestrator needs both).
type orderClient interface {
	agentpay.PaymentOrderClient
	agentpay.ConfirmedSettlementReader
}

func newAgentPay(b backend, control *Control, results agentpay.FulfillmentResultStore, log *slog.Logger) *AgentPay {
	return &AgentPay{log: log,
		provider: &agentpay.DynamicProvider{Configs: b.configs, Quotes: b.quotes, Binder: agentpay.RequestBinder{}, Price: quotedPrice},
		digest: agentpay.DigestFulfillmentOrchestrator{
			Payments: agentpay.PaymentOrchestrator{Configs: b.configs, Quotes: b.quotes,
				Orders: recordingOrders{orderClient: b.orders, control: control}, FrozenSettlements: b.frozen},
			Fulfillment:     b.fulfillment,
			Results:         results,
			FulfillmentMode: agentpay.FulfillmentModeDigest,
			// RenewInterval unset: the lease is renewed at half its time left.
		}}
}

// quoteKey carries a request's *Quote to quotedPrice; paidKey its *paid to
// recordingOrders.
type (
	quoteKey struct{}
	paidKey  struct{}
)

// paid is what the control plane's order needs beyond the quote: the
// payment's chain and asset, as signed.
type paid struct {
	quote   *Quote
	chainID int64
	asset   string
}

// quotedPrice is the SDK's business price: the request's quote.
func quotedPrice(ctx context.Context, _ *http.Request, _ agentpay.RequestBinding) (string, error) {
	q, ok := ctx.Value(quoteKey{}).(*Quote)
	if !ok || q.AmountUnits <= 0 {
		return "", errors.New("x402: no quote for the request")
	}
	return strconv.FormatInt(q.AmountUnits, 10), nil
}

// recordingOrders records each order with the control plane before AgentPay
// settles it (实施方案 v0.2, 五). Prepare and LoadConfirmedSettlement (a
// payment settled by an earlier attempt, whose order is recorded) are the
// client's.
type recordingOrders struct {
	orderClient
	control *Control
}

func (o recordingOrders) Settle(ctx context.Context, in agentpay.SettlePaymentOrderInput) (agentpay.SettlementResult, error) {
	p, ok := ctx.Value(paidKey{}).(*paid)
	if !ok {
		return agentpay.SettlementResult{}, errors.New("x402: no order to record")
	}
	if err := o.control.CreateOrder(ctx, p.quote.Order(in.PaymentOrderID, p.chainID, p.asset)); err != nil {
		// Not settled. Unless the control plane refused the order
		// (errFinal, which describe tells), the same payment can be sent
		// again.
		return agentpay.SettlementResult{}, &agentpay.SDKError{Code: agentpay.CodeAgentPayUnavailable, Retryable: !errors.Is(err, errFinal),
			Cause: fmt.Errorf("x402: record order %s: %w", in.PaymentOrderID, err)}
	}
	return o.orderClient.Settle(ctx, in)
}

func (p *AgentPay) Serve(w http.ResponseWriter, r *http.Request, q *Quote, fulfil Fulfil) {
	r = r.WithContext(context.WithValue(r.Context(), quoteKey{}, q))
	p.provider.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		retry, ok := agentpay.PaymentRetryFromContext(r.Context())
		if !ok {
			writeError(w, http.StatusInternalServerError, "server_error", "The payment could not be read")
			return
		}
		signed := retry.Payload.Accepted
		chainID, ok := chainOf(signed.Network)
		if !ok || signed.Asset == "" {
			writePayError(w, http.StatusBadRequest, "invalid_payment", "The payment is not for an EVM chain and asset", false)
			return
		}
		if signed.Amount != strconv.FormatInt(q.AmountUnits, 10) {
			writePayError(w, http.StatusConflict, "price_changed",
				"The payment was signed for another amount than this request costs now (prices change). Send the request again without payment, for a new quote", false)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), paidKey{}, &paid{quote: q, chainID: chainID, asset: signed.Asset}))
		if q.Stream {
			p.stream(w, r, retry, fulfil)
		} else {
			p.json(w, r, retry, fulfil)
		}
	})).ServeHTTP(w, r)
}

// chainOf is an EVM network's chain id ("eip155:968").
func chainOf(network string) (int64, bool) {
	s, ok := strings.CutPrefix(network, "eip155:")
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseInt(s, 10, 64)
	return id, err == nil && id > 0
}

// json answers a JSON request: the gateway's answer, whole, is the result.
func (p *AgentPay) json(w http.ResponseWriter, r *http.Request, retry agentpay.PaymentRetry, fulfil Fulfil) {
	out, err := p.digest.ExecuteJSON(r.Context(), r, retry,
		func(ctx context.Context, inv agentpay.DigestFulfillmentInvocation, _ *http.Request) (agentpay.FulfillmentResult, error) {
			rec := &recorder{header: http.Header{}}
			o := fulfil(ctx, rec, inv.PaymentOrderID)
			switch {
			case o.Refused:
				return agentpay.FulfillmentResult{}, refusal(o)
			case o.Truncated:
				return agentpay.FulfillmentResult{}, &agentpay.FulfillmentFailure{Cause: agentpay.ErrFulfillmentResultTooLarge,
					Code: "ANSWER_TOO_LARGE", Reason: "the answer is over the result limit"}
			}
			return agentpay.FulfillmentResult{StatusCode: rec.status, Header: rec.header, Body: rec.body.Bytes()}, nil
		})
	switch {
	case err != nil:
		p.fail(w, err)
	case out.FulfillmentPending:
		writePending(w, out)
	default:
		h := w.Header()
		maps.Copy(h, out.Result.Header)
		h.Set(agentpay.PaymentResponseHeader, out.Payment.Settlement.PaymentResponse)
		w.WriteHeader(out.Result.StatusCode)
		w.Write(out.Result.Body)
	}
}

// stream answers a streamed request: the SDK passes the gateway's events
// on as they come, and keeps them as the result; it writes the stream's end
// ([DONE]) itself once AgentPay has the hash.
func (p *AgentPay) stream(w http.ResponseWriter, r *http.Request, retry agentpay.PaymentRetry, fulfil Fulfil) {
	tw := &tracked{ResponseWriter: w}
	out, err := p.digest.ExecuteSSE(r.Context(), tw, r, retry,
		func(ctx context.Context, inv agentpay.DigestFulfillmentInvocation, _ *http.Request, sw *agentpay.DigestStreamWriter) error {
			ev := &events{sw: sw, header: http.Header{}}
			o := fulfil(ctx, ev, inv.PaymentOrderID)
			if o.Refused {
				return refusal(o)
			}
			return ev.finish(o)
		})
	switch {
	case err != nil && tw.wrote:
		// The stream had begun (the SDK sends its headers first): it ends
		// with the error, as an event, and no [DONE].
		if _, werr := tw.Write(p.describe(err).event()); werr == nil {
			http.NewResponseController(tw).Flush()
		}
	case err != nil:
		p.fail(w, err)
	case out.FulfillmentPending:
		writePending(w, out)
	}
}

// notStarted is a request the control plane did not let start
// (Server.fulfil): nothing was answered.
type notStarted struct{ status int }

func (e notStarted) Error() string { return fmt.Sprintf("x402: order not started (%d)", e.status) }

// refusal tells the SDK, and through it AgentPay, why fulfil did not run.
// A closed order (409) is final; else the control plane could not be asked,
// and the same payment can be sent again.
func refusal(o Outcome) error {
	if o.Status == http.StatusConflict {
		return &agentpay.FulfillmentFailure{Cause: notStarted{o.Status}, Code: "ORDER_CLOSED",
			Reason: "the order was answered, or refunded in full, before"}
	}
	return &agentpay.FulfillmentFailure{Cause: notStarted{o.Status}, Code: "ORDER_NOT_STARTED",
		Reason: "the order could not be started", Retryable: true}
}

// payError is how a stopped payment step is told to the client.
type payError struct {
	status    int
	code, msg string
	retryable bool
}

// describe says why the payment step stopped, and logs it.
func (p *AgentPay) describe(err error) payError {
	var r notStarted
	if errors.As(err, &r) {
		if r.status == http.StatusConflict {
			return payError{http.StatusConflict, "order_closed",
				"This payment's order is closed: it was answered, or refunded in full. For a new answer, send the request again without this payment, for a new quote", false}
		}
		return payError{http.StatusServiceUnavailable, "service_unavailable", "The request could not be started; send it again with the same payment", true}
	}
	if errors.Is(err, errFinal) {
		// The control plane refused the order (recordingOrders.Settle).
		p.log.Error("x402: order refused by the control plane; the payment was not taken", "err", err)
		return payError{http.StatusConflict, "order_refused", "This request cannot be sold; the payment was not taken. Do not send it again with this payment", false}
	}
	sdk := sdkError(err)
	// An SDKError's text is its code: the cause says what happened. Neither
	// carries the payment or the request.
	p.log.Warn("x402: payment step", "code", string(sdk.Code), "retryable", sdk.Retryable, "cause", fmt.Sprint(sdk.Cause))
	// AgentPay's codes as AgentPay names them: its payers act on them
	// (QUOTE_EXPIRED: quote again).
	code := string(sdk.Code)
	switch sdk.Code {
	case agentpay.CodePaymentSignatureInvalid, agentpay.CodeAgentAuthMetadataInvalid, agentpay.CodePaymentProfileUnsupported,
		agentpay.CodeQuoteExpired, agentpay.CodeQuoteNotFound, agentpay.CodeQuoteAlreadyConsumed,
		agentpay.CodeQuoteBindingMismatch, agentpay.CodeFrozenSettlementNotFound:
		return payError{http.StatusBadRequest, code, "The payment does not fit this request. Send the request again without payment, for a new quote", false}
	case agentpay.CodeSettlementRejected:
		return payError{http.StatusPaymentRequired, code, "The payment was rejected; nothing was taken", false}
	case agentpay.CodeServiceInactive:
		return payError{http.StatusServiceUnavailable, code, "Pay-per-request calls are paused", false}
	}
	if sdk.Retryable {
		return payError{http.StatusServiceUnavailable, code, "The payment step is unavailable; send the request again with the same payment", true}
	}
	return payError{http.StatusConflict, code, "The payment cannot be used for this request", false}
}

// fail answers a request the payment step stopped before any of the answer
// was sent.
func (p *AgentPay) fail(w http.ResponseWriter, err error) {
	e := p.describe(err)
	writePayError(w, e.status, e.code, e.msg, e.retryable)
}

// event is e as a stream's last event, for a stream that had begun.
func (e payError) event() []byte {
	b, _ := json.Marshal(map[string]any{"error": map[string]any{"message": e.msg, "type": "payment_error", "code": e.code, "retryable": e.retryable}})
	return append(append([]byte("data: "), b...), '\n', '\n')
}

// sdkError is err as the SDK classifies it (its classifyError is not
// exported): the payment step returns some of its errors bare. Anything
// else counts as AgentPay unavailable, as the SDK counts it.
func sdkError(err error) *agentpay.SDKError {
	var sdk *agentpay.SDKError
	if errors.As(err, &sdk) {
		return sdk
	}
	for _, c := range []struct {
		err  error
		code agentpay.Code
	}{
		{agentpay.ErrServiceInactive, agentpay.CodeServiceInactive},
		{agentpay.ErrPaymentSignatureInvalid, agentpay.CodePaymentSignatureInvalid},
		{agentpay.ErrAgentAuthMetadataInvalid, agentpay.CodeAgentAuthMetadataInvalid},
		{agentpay.ErrPaymentProfileUnsupported, agentpay.CodePaymentProfileUnsupported},
		{agentpay.ErrQuoteExpired, agentpay.CodeQuoteExpired},
		{agentpay.ErrQuoteNotFound, agentpay.CodeQuoteNotFound},
		{agentpay.ErrQuoteAlreadyConsumed, agentpay.CodeQuoteAlreadyConsumed},
		{agentpay.ErrQuoteBindingMismatch, agentpay.CodeQuoteBindingMismatch},
		{agentpay.ErrFrozenSettlementInvalid, agentpay.CodeQuoteBindingMismatch},
		{agentpay.ErrFrozenSettlementNotFound, agentpay.CodeFrozenSettlementNotFound},
		{agentpay.ErrFulfillmentLeaseLost, agentpay.CodeFulfillmentLeaseLost},
	} {
		if errors.Is(err, c.err) {
			return &agentpay.SDKError{Code: c.code, Cause: err}
		}
	}
	return &agentpay.SDKError{Code: agentpay.CodeAgentPayUnavailable, Retryable: true, Cause: err}
}

func writePayError(w http.ResponseWriter, status int, code, msg string, retryable bool) {
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	if retryable {
		h.Set("Retry-After", "3")
	}
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": msg, "type": "payment_error", "code": code, "retryable": retryable}})
}

// writePending: the payment is not confirmed yet, so nothing was answered;
// the same payment is to be sent again (as AgentPay's example provider).
func writePending(w http.ResponseWriter, out agentpay.FulfillmentOutcome) {
	after := out.Payment.Settlement.RetryAfterSeconds
	if after <= 0 {
		after = 3
	}
	h := w.Header()
	h.Set("Retry-After", strconv.Itoa(after))
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{"status": "SETTLEMENT_PENDING", "payment_order_id": out.Payment.Order.PaymentOrderID})
}

// recorder keeps a JSON answer whole, as the result.
type recorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}

func (r *recorder) Write(b []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	return r.body.Write(b)
}

// tracked reports whether anything was written to the client. Unwrap lets
// the SDK reach the connection's Flush and write deadlines.
type tracked struct {
	http.ResponseWriter
	wrote bool
}

func (t *tracked) WriteHeader(status int) {
	t.wrote = true
	t.ResponseWriter.WriteHeader(status)
}

func (t *tracked) Write(b []byte) (int, error) {
	t.wrote = true
	return t.ResponseWriter.Write(b)
}

func (t *tracked) Unwrap() http.ResponseWriter { return t.ResponseWriter }

// sseDone is the gateway's end of stream, which the SDK writes itself
// (agentpay.DefaultSSETerminator) once AgentPay has the hash.
var sseDone = []byte("data: [DONE]")

// errorEvent is the gateway's error answer as an event: its JSON as it is
// (on one line), or else one saying what the status was.
func errorEvent(status int, body []byte) []byte {
	var line bytes.Buffer
	if json.Valid(body) && json.Compact(&line, body) == nil && bytes.HasPrefix(line.Bytes(), []byte("{")) {
		return append(append([]byte("data: "), line.Bytes()...), '\n', '\n')
	}
	b, _ := json.Marshal(map[string]any{"error": map[string]any{"message": fmt.Sprintf("The gateway answered %d", status), "type": "upstream_error"}})
	return append(append([]byte("data: "), b...), '\n', '\n')
}

// cutShort ends a stream the gateway broke off, in place of [DONE].
var cutShort = []byte(`data: {"error":{"message":"The answer was cut short","type":"upstream_error"}}` + "\n\n")

var emptyReplyEvent = []byte(`data: {"error":{"message":"` + emptyReplyMessage + `","type":"upstream_error"}}` + "\n\n")

// events passes the gateway's answer to the SDK's stream writer, which has
// sent the client 200 and its event-stream headers already. An event stream
// goes on event by event, but its [DONE]. Any other answer (the gateway's
// error) is held whole, and ends the stream as an error event.
type events struct {
	sw      *agentpay.DigestStreamWriter
	header  http.Header
	status  int
	sse     bool
	pending []byte // the stream's unfinished event
	held    bytes.Buffer
	err     error
}

func (e *events) Header() http.Header { return e.header }

func (e *events) WriteHeader(status int) {
	if e.status != 0 {
		return
	}
	e.status = status
	e.sse = status >= 200 && status < 300 && strings.HasPrefix(e.header.Get("Content-Type"), "text/event-stream")
}

func (e *events) Write(b []byte) (int, error) {
	e.WriteHeader(http.StatusOK)
	if e.err != nil {
		return 0, e.err
	}
	if !e.sse {
		return e.held.Write(b)
	}
	e.pending = append(e.pending, b...)
	for {
		i := bytes.Index(e.pending, []byte("\n\n"))
		if i < 0 {
			return len(b), nil
		}
		event := e.pending[:i+2]
		if !bytes.Equal(bytes.TrimSpace(event), sseDone) {
			if _, err := e.sw.Write(event); err != nil {
				// Never the client's leaving (the SDK keeps the answer then).
				e.err = fmt.Errorf("%w: %w", errNotKept, err)
				return 0, e.err
			}
		}
		e.pending = e.pending[i+2:]
	}
}

func (e *events) Flush() {
	if e.sse && e.err == nil {
		e.sw.Flush()
	}
}

// errNotKept is a write of the answer the provider SDK refused: its lease was
// lost, or the answer passed its result limit.
var errNotKept = errors.New("x402: the answer could not be kept")

// finish ends the answer once the gateway's is over.
func (e *events) finish(o Outcome) error {
	if e.err != nil {
		return e.err
	}
	if !e.sse {
		return e.sw.SetTerminator(errorEvent(e.status, e.held.Bytes()))
	}
	if rest := bytes.TrimSpace(e.pending); len(rest) > 0 && !bytes.Equal(rest, sseDone) {
		if _, err := e.sw.Write(e.pending); err != nil {
			return err
		}
	}
	if o.EmptyReply {
		return e.sw.SetTerminator(emptyReplyEvent)
	}
	if o.Result != "ok" {
		return e.sw.SetTerminator(cutShort)
	}
	return nil
}
