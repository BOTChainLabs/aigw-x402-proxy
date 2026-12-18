package proxy

import (
	"io"
	"net/http"
	"strings"
	"testing"

	agentpay "github.com/BOTChainLabs/agentpay-provider-go"
)

// send is r.pay from a browser page at origin ("" for none).
func (r *paidRig) send(t *testing.T, method, origin, body string, p payment) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(method, r.proxy.URL+"/v1/chat/completions", strings.NewReader(body))
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	if method == http.MethodOptions {
		req.Header.Set("Access-Control-Request-Method", "POST")
		req.Header.Set("Access-Control-Request-Headers", "content-type,payment-signature,x-agentpay-quote-id")
	} else {
		req.Header.Set("Content-Type", "application/json")
	}
	if p.signature != "" {
		req.Header.Set(agentpay.PaymentSignatureHeader, p.signature)
		req.Header.Set(agentpay.QuoteIDHeader, p.quoteID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp
}

const exposed = "PAYMENT-REQUIRED, PAYMENT-RESPONSE, Retry-After"

// The AgentPay page, test or production, makes a paid call from a browser:
// its preflight is answered 204, and the 402, the 202 and the 200 name it
// and expose the headers it reads. Another origin gets no CORS headers:
// its preflight is not found, so a browser stops the call there.
func TestCORS(t *testing.T) {
	// As the gateway, which allows any origin: the proxy's headers stand.
	gatewayCORS := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Expose-Headers", "*")
		jsonAnswer(w, r)
	}
	for _, origin := range []string{"https://agentpay.bohr.life", "https://agentpay.botchain.ai"} {
		r := newPaidRig(t, gatewayCORS)
		pre := r.send(t, http.MethodOptions, origin, chatBody, payment{})
		if pre.StatusCode != http.StatusNoContent || pre.Header.Get("Access-Control-Allow-Origin") != origin ||
			pre.Header.Get("Access-Control-Allow-Methods") != "POST" ||
			pre.Header.Get("Access-Control-Allow-Headers") != "Content-Type, PAYMENT-SIGNATURE, X-AgentPay-Quote-Id" {
			t.Fatalf("%s preflight: %d %v", origin, pre.StatusCode, pre.Header)
		}
		if r.gatewayCalls() != 0 {
			t.Fatal("a preflight called the gateway")
		}

		quoted := r.send(t, http.MethodPost, origin, chatBody, payment{})
		if quoted.StatusCode != http.StatusPaymentRequired || quoted.Header.Get(agentpay.PaymentRequiredHeader) == "" ||
			quoted.Header.Get("Access-Control-Allow-Origin") != origin || quoted.Header.Get("Access-Control-Expose-Headers") != exposed {
			t.Fatalf("%s 402: %d %v", origin, quoted.StatusCode, quoted.Header)
		}

		paid := sign(t, r.quote(t, chatBody), "c1")
		r.ap.mu.Lock()
		r.ap.pending = true
		r.ap.mu.Unlock()
		wait := r.send(t, http.MethodPost, origin, chatBody, paid)
		if wait.StatusCode != http.StatusAccepted || wait.Header.Get("Retry-After") == "" ||
			wait.Header.Get("Access-Control-Allow-Origin") != origin || wait.Header.Get("Access-Control-Expose-Headers") != exposed {
			t.Fatalf("%s 202: %d %v", origin, wait.StatusCode, wait.Header)
		}
		r.ap.mu.Lock()
		r.ap.pending = false
		r.ap.mu.Unlock()
		ok := r.send(t, http.MethodPost, origin, chatBody, paid)
		if ok.StatusCode != http.StatusOK || ok.Header.Get(agentpay.PaymentResponseHeader) != payResp ||
			ok.Header.Get("Access-Control-Allow-Origin") != origin || ok.Header.Get("Access-Control-Expose-Headers") != exposed {
			t.Fatalf("%s 200: %d %v", origin, ok.StatusCode, ok.Header)
		}

		r = newPaidRig(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			sseAnswer(w, r)
		})
		sse := r.send(t, http.MethodPost, origin, streamBody, sign(t, r.quote(t, streamBody), "c2"))
		if sse.StatusCode != http.StatusOK || !strings.HasPrefix(sse.Header.Get("Content-Type"), "text/event-stream") ||
			sse.Header.Get("Access-Control-Allow-Origin") != origin || sse.Header.Get("Access-Control-Expose-Headers") != exposed {
			t.Fatalf("%s stream: %d %v", origin, sse.StatusCode, sse.Header)
		}
	}

	r := newPaidRig(t, jsonAnswer)
	for _, origin := range []string{"https://evil.example", "http://agentpay.bohr.life", ""} {
		pre := r.send(t, http.MethodOptions, origin, chatBody, payment{})
		quoted := r.send(t, http.MethodPost, origin, chatBody, payment{})
		if pre.StatusCode != http.StatusNotFound || quoted.StatusCode != http.StatusPaymentRequired {
			t.Fatalf("%q: preflight %d, quote %d", origin, pre.StatusCode, quoted.StatusCode)
		}
		for _, resp := range []*http.Response{pre, quoted} {
			for k := range resp.Header {
				if strings.HasPrefix(k, "Access-Control-") {
					t.Fatalf("%q: %s %v", origin, k, resp.Header)
				}
			}
		}
	}
}
