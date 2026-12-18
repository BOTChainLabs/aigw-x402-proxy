package proxy

import "net/http"

// corsOrigins are the pages that may call the proxy from a browser: the
// AgentPay developer platform (its 接入 page), test and production.
var corsOrigins = map[string]bool{
	"https://agentpay.bohr.life":   true,
	"https://agentpay.botchain.ai": true,
}

// cors lets those pages make a paid call: their preflight is answered 204
// here, and each answer to them names the page and exposes what it reads:
// the quote on a 402 (PAYMENT-REQUIRED), the receipt on a 200
// (PAYMENT-RESPONSE) and the wait on a 202 (Retry-After). Other origins get
// no CORS headers from the proxy, so a browser stops their paid calls at the
// preflight. The gateway's own headers, on the answers passed through from
// it, are left as they are.
func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Add("Vary", "Origin")
		origin := r.Header.Get("Origin")
		if !corsOrigins[origin] {
			next.ServeHTTP(w, r)
			return
		}
		h.Set("Access-Control-Allow-Origin", origin)
		if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
			h.Set("Access-Control-Allow-Methods", "POST")
			h.Set("Access-Control-Allow-Headers", "Content-Type, PAYMENT-SIGNATURE, X-AgentPay-Quote-Id")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		h.Set("Access-Control-Expose-Headers", "PAYMENT-REQUIRED, PAYMENT-RESPONSE, Retry-After")
		next.ServeHTTP(w, r)
	})
}
