// Package proxy is the AI Gateway's x402 payment proxy: it runs in the
// gateway's Phala CVM, behind the paid domain, and sells chat completions per
// request. It checks a request, quotes its highest possible cost, takes the
// payment through AgentPay (the provider SDK), calls the gateway with the
// internal x402 API key (provider.aci_verified on for TEE models), streams
// the answer back, keeps it on the CVM's encrypted volume for retries, and
// reports the outcome to the control plane, which settles the order and
// refunds the unused part (AI Gateway 接入 AgentPay 实施方案 v0.2).
//
// Prompts and answers stay in the CVM: the control plane gets the model,
// token bounds, prices, the order id and the gateway's request id; AgentPay
// gets only a hash of the answer. Logs carry order ids and statuses only.
package proxy

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the proxy's environment, read and checked before it starts.
type Config struct {
	Listen string // LISTEN_ADDR
	// GatewayURL is the gateway inside the CVM; GatewayHost the Host header
	// every call carries: the gateway's domain. A TEE model's requests are
	// served only by verified TEE upstreams through aci_verified
	// (Chat.Verify), not through the Host.
	GatewayURL  *url.URL
	GatewayHost string
	GatewayKey  string // X402_GATEWAY_API_KEY: the x402 account's key
	// ControlURL and ControlToken are the control plane's, as the gateway's.
	ControlURL   *url.URL
	ControlToken string
	ResultsDir   string        // X402_RESULTS_DIR, on the encrypted volume
	ResultTTL    time.Duration // X402_RESULT_TTL
	MaxBody      int64         // X402_MAX_BODY_BYTES
	// DefaultMaxTokens is the output bound of a request that sets none, as
	// the control plane's OUTPUT_RESERVE_TOKENS.
	DefaultMaxTokens int64
	// MaxOutputTokens bounds max_tokens below each model's own limit
	// (X402_MAX_OUTPUT_TOKENS): an answer, a stream's events included, must
	// fit the provider SDK's 8 MB result limit, about 250 bytes a token.
	MaxOutputTokens int64
	// AgentPay: its base URL (AGENTPAY_BASE_URL), the paid chat
	// completions' service (AGENTPAY_SERVICE_ID) and the provider API key
	// (AGENTPAY_PROVIDER_API_KEY). None set: payments are not configured,
	// and paid calls answer 503.
	AgentPayURL, AgentPayServiceID, AgentPayKey string
}

// Payments reports whether AgentPay is configured.
func (c *Config) Payments() bool { return c.AgentPayURL != "" }

// LoadConfig reads the environment.
func LoadConfig() (*Config, error) {
	c := &Config{
		Listen:            cmp.Or(os.Getenv("LISTEN_ADDR"), ":8080"),
		GatewayHost:       cmp.Or(os.Getenv("GATEWAY_HOST"), "aigw-gateway.botchain.ai"),
		GatewayKey:        os.Getenv("X402_GATEWAY_API_KEY"),
		ControlToken:      os.Getenv("CONTROL_TOKEN"),
		ResultsDir:        cmp.Or(os.Getenv("X402_RESULTS_DIR"), "/data/results"),
		AgentPayServiceID: strings.TrimSpace(os.Getenv("AGENTPAY_SERVICE_ID")),
		AgentPayKey:       strings.TrimSpace(os.Getenv("AGENTPAY_PROVIDER_API_KEY")),
	}
	var err error
	if c.GatewayURL, err = httpURL("GATEWAY_URL", cmp.Or(os.Getenv("GATEWAY_URL"), "http://private-ai-gateway:8086")); err != nil {
		return nil, err
	}
	if c.ControlURL, err = httpURL("CONTROL_URL", os.Getenv("CONTROL_URL")); err != nil {
		return nil, err
	}
	switch {
	case c.GatewayKey == "":
		return nil, errors.New("set X402_GATEWAY_API_KEY, the x402 account's API key")
	case len(c.ControlToken) < 32:
		return nil, errors.New("set CONTROL_TOKEN, the control plane's token (at least 32 characters)")
	case strings.ContainsAny(c.GatewayHost, "/:@ "):
		return nil, errors.New("GATEWAY_HOST is a host name, the gateway's domain")
	}
	if c.ResultTTL, err = duration("X402_RESULT_TTL", time.Hour, time.Minute); err != nil {
		return nil, err
	}
	if c.MaxBody, err = integer("X402_MAX_BODY_BYTES", 1<<20, 1024); err != nil {
		return nil, err
	}
	if c.MaxBody > 2<<20 {
		return nil, errors.New("X402_MAX_BODY_BYTES is at most 2097152: the provider SDK binds a payment to bodies of up to 2 MiB")
	}
	if c.DefaultMaxTokens, err = integer("X402_DEFAULT_MAX_TOKENS", 1024, 1); err != nil {
		return nil, err
	}
	if c.MaxOutputTokens, err = integer("X402_MAX_OUTPUT_TOKENS", 16384, 1); err != nil {
		return nil, err
	}
	if c.MaxOutputTokens > 32768 {
		return nil, errors.New("X402_MAX_OUTPUT_TOKENS is at most 32768: longer answers may not fit the 8 MB result limit")
	}
	if c.DefaultMaxTokens > c.MaxOutputTokens {
		return nil, errors.New("X402_DEFAULT_MAX_TOKENS is above X402_MAX_OUTPUT_TOKENS")
	}
	switch base := os.Getenv("AGENTPAY_BASE_URL"); {
	case base == "" && c.AgentPayServiceID == "" && c.AgentPayKey == "":
	case base == "" || c.AgentPayServiceID == "" || c.AgentPayKey == "":
		return nil, errors.New("set all of AGENTPAY_BASE_URL, AGENTPAY_SERVICE_ID and AGENTPAY_PROVIDER_API_KEY, or none (payments off)")
	default:
		u, err := httpURL("AGENTPAY_BASE_URL", base)
		if err != nil {
			return nil, err
		}
		c.AgentPayURL = u.String()
	}
	return c, nil
}

func httpURL(name, s string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimRight(s, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" {
		return nil, fmt.Errorf("set %s to an http(s) address", name)
	}
	return u, nil
}

func duration(name string, def, least time.Duration) (time.Duration, error) {
	s := os.Getenv(name)
	if s == "" {
		return def, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < least {
		return 0, fmt.Errorf("%s is a duration of at least %s, such as 1h", name, least)
	}
	return d, nil
}

func integer(name string, def, least int64) (int64, error) {
	s := os.Getenv(name)
	if s == "" {
		return def, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < least {
		return 0, fmt.Errorf("%s is an integer of at least %d", name, least)
	}
	return n, nil
}
