package proxy

import (
	"strings"
	"testing"
)

// base is the least environment the proxy starts with.
func base(t *testing.T) {
	t.Setenv("X402_GATEWAY_API_KEY", "sk-bcai-x402")
	t.Setenv("CONTROL_TOKEN", strings.Repeat("c", 32))
	t.Setenv("CONTROL_URL", "http://controlplane:8095")
}

func TestLoadConfig(t *testing.T) {
	base(t)
	c, err := LoadConfig()
	if err != nil || c.Payments() || c.MaxOutputTokens != 16384 || c.DefaultMaxTokens != 1024 || c.MaxBody != 1<<20 {
		t.Fatalf("%+v, %v", c, err)
	}
	t.Setenv("AGENTPAY_BASE_URL", "https://agentpay.example/api/")
	t.Setenv("AGENTPAY_SERVICE_ID", "svc_chat")
	t.Setenv("AGENTPAY_PROVIDER_API_KEY", " ak_test ")
	c, err = LoadConfig()
	if err != nil || !c.Payments() || c.AgentPayURL != "https://agentpay.example/api" || c.AgentPayServiceID != "svc_chat" || c.AgentPayKey != "ak_test" {
		t.Fatalf("%+v, %v", c, err)
	}
}

func TestLoadConfigRefused(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"AgentPay without its key":     {"AGENTPAY_BASE_URL": "https://agentpay.example", "AGENTPAY_SERVICE_ID": "svc"},
		"AgentPay key alone":           {"AGENTPAY_PROVIDER_API_KEY": "ak"},
		"AgentPay not http":            {"AGENTPAY_BASE_URL": "ftp://agentpay.example", "AGENTPAY_SERVICE_ID": "svc", "AGENTPAY_PROVIDER_API_KEY": "ak"},
		"output cap over the limit":    {"X402_MAX_OUTPUT_TOKENS": "40000"},
		"default above the output cap": {"X402_MAX_OUTPUT_TOKENS": "512"},
		"body over the SDK's limit":    {"X402_MAX_BODY_BYTES": "3000000"},
	} {
		t.Run(name, func(t *testing.T) {
			base(t)
			for k, v := range env {
				t.Setenv(k, v)
			}
			if c, err := LoadConfig(); err == nil {
				t.Fatalf("accepted: %+v", c)
			}
		})
	}
}
