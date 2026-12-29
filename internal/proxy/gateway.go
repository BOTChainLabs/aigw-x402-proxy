package proxy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Gateway forwards to the AI Gateway inside the CVM, as the x402 account,
// on the gateway's host.
type Gateway struct {
	base *url.URL
	host string
	key  string
	http *http.Client
}

// upstreamWait bounds the wait for the gateway's response headers: a JSON
// answer comes whole, after the model finished, and the gateway waits up to
// 600 s between upstream reads.
const upstreamWait = 11 * time.Minute

// writeWait bounds each write to a paid client: one that stops reading
// would otherwise hold the handler and the gateway's upstream call open.
var writeWait = time.Minute

const emptyReplyMessage = "The gateway returned no usable reply"

func NewGateway(base *url.URL, host, key string) *Gateway {
	t := direct()
	t.ResponseHeaderTimeout = upstreamWait
	t.DialContext = (&net.Dialer{Timeout: 10 * time.Second}).DialContext
	return &Gateway{base: base, host: host, key: key,
		http: &http.Client{Transport: t,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

// Outcome is what came of forwarding a chat request.
type Outcome struct {
	Status int
	Header http.Header
	// Body is the answer as served, for replay; nil when it was longer than
	// the capture limit (Truncated).
	Body      []byte
	Truncated bool
	// GatewayID is the gateway's id of the request (its response's "id"),
	// under which it reports usage; empty if none was seen.
	GatewayID string
	ReceiptID string
	// Result is ok (answered in full), error (the gateway answered an
	// error, or could not be reached) or interrupted (the answer was cut
	// short: the client or the upstream left).
	Result string
	// EmptyReply means the gateway finished without assistant text or a refusal.
	EmptyReply bool
	// Refused: the control plane did not let the order be answered (see
	// Server.fulfil); the gateway was not called and nothing is reported.
	Refused bool
}

// hopHeaders are not passed on: hop-by-hop headers, the length (a stream
// is re-chunked) and cookies.
var hopHeaders = []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer",
	"Transfer-Encoding", "Upgrade", "Content-Length", "Set-Cookie"}

// Chat sends body to the gateway's /v1/chat/completions and serves the
// answer on w: a JSON answer once whole, a stream chunk by chunk as it
// comes. If ctx ends, the gateway call is cancelled, and the gateway
// records the attempt as the client's leaving.
func (g *Gateway) Chat(ctx context.Context, w http.ResponseWriter, body []byte, stream bool) Outcome {
	req, err := g.request(ctx, http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return unreachable(w)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+g.key)
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	resp, err := g.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return Outcome{Status: 499, Result: "interrupted"}
		}
		return unreachable(w)
	}
	defer resp.Body.Close()
	out := Outcome{Status: resp.StatusCode, Header: chatHeaders(resp.Header), ReceiptID: resp.Header.Get("X-Receipt-Id")}
	ok := resp.StatusCode >= 200 && resp.StatusCode < 300
	sse := ok && strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream")
	if !sse {
		// Whole: the gateway sent it once the model finished.
		// Kept for replay up to the provider SDK's result limit; a longer
		// answer is still served in full.
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResult+1))
		if len(body) > maxResult {
			out.Truncated = true
		}
		out.GatewayID = jsonID(body)
		if ok && readErr == nil && !out.Truncated && !hasJSONReply(body) {
			writeError(w, http.StatusBadGateway, "upstream_error", emptyReplyMessage)
			return Outcome{Status: http.StatusBadGateway, GatewayID: out.GatewayID, Result: "error", EmptyReply: true}
		}
		maps.Copy(w.Header(), out.Header)
		w.WriteHeader(resp.StatusCode)
		dw := deadlineWriter{w}
		_, writeErr := dw.Write(body)
		if out.Truncated && writeErr == nil {
			_, readErr = io.Copy(dw, resp.Body)
		}
		switch {
		case !ok:
			out.Result = "error"
		case readErr != nil || writeErr != nil:
			out.Result = "interrupted"
		default:
			out.Result = "ok"
		}
		if !out.Truncated {
			out.Body = body
		}
		return out
	}
	maps.Copy(w.Header(), out.Header)
	captured, over, done, werr := relay(w, resp)
	out.Truncated = over
	if !over {
		out.Body = captured
	}
	out.GatewayID = streamID(captured)
	switch {
	case errors.Is(werr, errNotKept):
		// The provider SDK would not keep the answer (its lease lost, past
		// its result limit): it stopped on our side, so it is not charged.
		out.Result = "error"
	case !done:
		out.Result = "interrupted"
	case !over && !hasStreamReply(captured):
		out.Result, out.EmptyReply = "error", true
	default:
		out.Result = "ok"
	}
	return out
}

type replyText struct {
	Content string `json:"content"`
	Refusal string `json:"refusal"`
}

func (r replyText) present() bool {
	return strings.TrimSpace(r.Content) != "" || strings.TrimSpace(r.Refusal) != ""
}

func hasJSONReply(body []byte) bool {
	var completion struct {
		Choices []struct {
			Message replyText `json:"message"`
		} `json:"choices"`
	}
	return json.Unmarshal(body, &completion) == nil && len(completion.Choices) == 1 && completion.Choices[0].Message.present()
}

func hasStreamReply(body []byte) bool {
	var data []byte
	for line := range bytes.Lines(body) {
		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			if streamEventHasReply(data) {
				return true
			}
			data = data[:0]
		} else if field, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			data = append(data, field...)
			data = append(data, '\n')
		}
	}
	return streamEventHasReply(data)
}

func streamEventHasReply(data []byte) bool {
	if len(data) == 0 {
		return false
	}
	var event struct {
		Choices []struct {
			Delta replyText `json:"delta"`
		} `json:"choices"`
	}
	return json.Unmarshal(data, &event) == nil && len(event.Choices) == 1 && event.Choices[0].Delta.present()
}

// relay serves an event stream as it comes, flushing each read, and keeps
// its first maxResult bytes; over reports that it was longer. done reports
// whether it ended with the stream's [DONE] event (unknown, so true, past
// the limit): false when the client left or the gateway broke off. werr is
// the write that stopped it, if one did.
func relay(w http.ResponseWriter, resp *http.Response) (captured []byte, over, done bool, werr error) {
	w.WriteHeader(resp.StatusCode)
	flusher, _ := w.(http.Flusher)
	var buf bytes.Buffer
	chunk := make([]byte, 32<<10)
	for {
		n, readErr := resp.Body.Read(chunk)
		if n > 0 {
			if !over && buf.Len()+n > maxResult {
				over = true
			}
			if !over {
				buf.Write(chunk[:n])
			}
			if _, err := (deadlineWriter{w}).Write(chunk[:n]); err != nil {
				return buf.Bytes(), over, false, err
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return buf.Bytes(), over, false, nil
		}
	}
	body := buf.Bytes()
	return body, over, over || bytes.Contains(lastEvent(body), []byte("[DONE]")), nil
}

// deadlineWriter gives each write to the client writeWait to complete.
type deadlineWriter struct{ w http.ResponseWriter }

func (d deadlineWriter) Write(p []byte) (int, error) {
	// Not every ResponseWriter has deadlines (tests' recorders): then none.
	_ = http.NewResponseController(d.w).SetWriteDeadline(time.Now().Add(writeWait))
	return d.w.Write(p)
}

// lastEvent is the end of a stream, where its [DONE] is.
func lastEvent(b []byte) []byte {
	b = bytes.TrimRight(b, "\r\n")
	if i := bytes.LastIndex(b, []byte("data:")); i >= 0 {
		return b[i:]
	}
	return nil
}

// jsonID is the top-level "id" of a JSON answer, read from its start, so an
// answer cut at the capture limit still gives it: the gateway keeps the
// upstream's key order (serde_json preserve_order) and rewrites id in place,
// and the upstreams write id first. The key must match exactly.
func jsonID(body []byte) string {
	dec := json.NewDecoder(bytes.NewReader(body))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return ""
	}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return ""
		}
		if key, _ := t.(string); key == "id" {
			var id string
			if dec.Decode(&id) != nil {
				return ""
			}
			return id
		}
		var skip json.RawMessage
		if dec.Decode(&skip) != nil {
			return ""
		}
	}
	return ""
}

// streamID is the "id" of a stream's first chunk that has one, read from
// what was kept of it: its start, even for a stream longer than the limit.
func streamID(captured []byte) string {
	for line := range bytes.Lines(captured) {
		data, ok := bytes.CutPrefix(line, []byte("data:"))
		if !ok {
			continue
		}
		if id := jsonID(bytes.TrimSpace(data)); id != "" {
			return id
		}
	}
	return ""
}

func unreachable(w http.ResponseWriter) Outcome {
	writeError(w, http.StatusBadGateway, "upstream_error", "The gateway could not be reached")
	return Outcome{Status: http.StatusBadGateway, Result: "error"}
}

// request builds a call to the gateway: its address, its host.
func (g *Gateway) request(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, g.base.String()+path, body)
	if err != nil {
		return nil, err
	}
	// The gateway routes by this Host (a TEE-only domain finds only TEE
	// models): never the client's.
	req.Host = g.host
	return req, nil
}

// Pass forwards a public GET (models, attestation, sessions) as it is: no
// credentials, the gateway's host, the answer copied back.
func (g *Gateway) Pass(w http.ResponseWriter, r *http.Request, path string) {
	g.get(w, r, path, false)
}

// get forwards a GET, with the x402 key when withKey.
func (g *Gateway) get(w http.ResponseWriter, r *http.Request, path string, withKey bool) {
	if r.URL.RawQuery != "" {
		path += "?" + r.URL.RawQuery
	}
	req, err := g.request(r.Context(), http.MethodGet, path, nil)
	if err != nil {
		unreachable(w)
		return
	}
	req.Header.Set("Accept", cmp.Or(r.Header.Get("Accept"), "application/json"))
	if withKey {
		req.Header.Set("Authorization", "Bearer "+g.key)
	}
	resp, err := g.http.Do(req)
	if err != nil {
		unreachable(w)
		return
	}
	defer resp.Body.Close()
	maps.Copy(w.Header(), passHeaders(resp.Header))
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, io.LimitReader(resp.Body, 16<<20))
}

func passHeaders(h http.Header) http.Header {
	out := h.Clone()
	for _, k := range hopHeaders {
		out.Del(k)
	}
	return out
}

// chatHeaders are the gateway's headers a paid answer carries, without its
// CORS headers: the proxy answers browsers by its own (cors).
func chatHeaders(h http.Header) http.Header {
	out := passHeaders(h)
	for k := range out {
		if strings.HasPrefix(k, "Access-Control-") {
			delete(out, k)
		}
	}
	return out
}

// writeError answers an OpenAI-style error.
func writeError(w http.ResponseWriter, status int, typ, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": msg, "type": typ}})
}
