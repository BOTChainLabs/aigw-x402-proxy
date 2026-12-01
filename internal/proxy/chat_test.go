package proxy

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestParseChat(t *testing.T) {
	ok := map[string]struct {
		body      string
		stream    bool
		maxTokens int64
	}{
		"text":            {`{"model":"openai/gpt-oss-120b","messages":[{"role":"user","content":"hi"}]}`, false, 1024},
		"text parts":      {`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}],"stream":true,"max_tokens":50}`, true, 50},
		"smaller of both": {`{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":500,"max_completion_tokens":300}`, false, 300},
		"completion only": {`{"model":"m","messages":[{"role":"user","content":"hi"}],"max_completion_tokens":70}`, false, 70},
		"n 1, nulls":      {`{"model":"m","messages":[{"role":"system","content":null},{"role":"user","content":"x"}],"n":1,"tools":null,"stream":null}`, false, 1024},
		"text modality":   {`{"model":"m","messages":[{"role":"user","content":"hi"}],"modalities":["text"]}`, false, 1024},
	}
	for name, c := range ok {
		got, err := ParseChat([]byte(c.body), 1024)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if got.Stream != c.stream || got.MaxTokens != c.maxTokens {
			t.Errorf("%s: stream %v, max tokens %d", name, got.Stream, got.MaxTokens)
		}
		// The gateway gets one bound, as max_tokens, and the rest as sent.
		var fwd map[string]any
		json.Unmarshal(got.Body, &fwd)
		if fwd["max_tokens"] != float64(c.maxTokens) || fwd["max_completion_tokens"] != nil || fwd["messages"] == nil {
			t.Errorf("%s: forwarded %s", name, got.Body)
		}
	}
	bad := map[string]string{
		"not JSON":       `{"model":`,
		"not an object":  `[1]`,
		"no model":       `{"messages":[{"role":"user","content":"hi"}]}`,
		"model path":     `{"model":"../admin","messages":[{"role":"user","content":"hi"}]}`,
		"model space":    `{"model":"a b","messages":[{"role":"user","content":"hi"}]}`,
		"no messages":    `{"model":"m"}`,
		"empty messages": `{"model":"m","messages":[]}`,
		"image":          `{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://x/y.png"}}]}]}`,
		"audio in":       `{"model":"m","messages":[{"role":"user","content":[{"type":"input_audio","input_audio":{"data":"AAAA"}}]}]}`,
		"text not text":  `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":5}]}]}`,
		// Go would match "Type" to type; the gateway sees an image part.
		"image as Type text": `{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","Type":"text","text":"x","image_url":{"url":"https://x/y.png"}}]}]}`,
		"text with extra":    `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"x","image_url":{"url":"https://x/y.png"}}]}]}`,
		"Text key":           `{"model":"m","messages":[{"role":"user","content":[{"type":"text","Text":"x"}]}]}`,
		"null text":          `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":null}]}]}`,
		"content number":     `{"model":"m","messages":[{"role":"user","content":5}]}`,
		"tools":              `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function"}]}`,
		"tool calls":         `{"model":"m","messages":[{"role":"assistant","tool_calls":[{"id":"1"}]}]}`,
		"functions":          `{"model":"m","messages":[{"role":"user","content":"hi"}],"functions":[]}`,
		"audio out":          `{"model":"m","messages":[{"role":"user","content":"hi"}],"audio":{"voice":"x"}}`,
		"n 2":                `{"model":"m","messages":[{"role":"user","content":"hi"}],"n":2}`,
		"stream string":      `{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":"yes"}`,
		"zero max":           `{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":0}`,
		"fraction max":       `{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":1.5}`,
		"audio modality":     `{"model":"m","messages":[{"role":"user","content":"hi"}],"modalities":["text","audio"]}`,
	}
	for name, body := range bad {
		if _, err := ParseChat([]byte(body), 1024); err == nil {
			t.Errorf("%s: accepted", name)
		} else if _, ok := err.(badRequest); !ok {
			t.Errorf("%s: %T", name, err)
		}
	}
}

// A bound the client set above the model's limit is refused; the default is
// lowered to it instead.
func TestChatFit(t *testing.T) {
	c, _ := ParseChat([]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":5000}`), 1024)
	if err := c.Fit(4096); err == nil {
		t.Fatal("max_tokens above the model's limit accepted")
	}
	if err := c.Fit(0); err != nil {
		t.Fatalf("no known limit: %v", err)
	}
	c, _ = ParseChat([]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`), 1024)
	if err := c.Fit(512); err != nil || c.MaxTokens != 512 || !strings.Contains(string(c.Body), `"max_tokens":512`) {
		t.Fatalf("default lowered: %v %d %s", err, c.MaxTokens, c.Body)
	}
}

// The plan's example (实施方案 v0.2, 五): a 2,000-byte body, max_tokens
// 1,000, gpt-oss-120b's prices: 1,033 units.
func TestQuote(t *testing.T) {
	m := &Model{ID: "openai/gpt-oss-120b", Pricing: map[string]string{"prompt": "0.000000165", "completion": "0.00000066"}}
	c := &Chat{Model: m.ID, Body: make([]byte, 2000), MaxTokens: 1000, Stream: true}
	q, err := NewQuote(c, m)
	if err != nil || q.InputMax != 2256 || q.OutputMax != 1000 || q.AmountUnits != 1033 || !q.Stream {
		t.Fatalf("%+v %v", q, err)
	}
	o := q.Order("ord_1", 9688, "0xaa")
	if o.PaidUnits != 1033 || o.PriceInput != "0.000000165" || o.InputMax != 2256 || o.PriceCacheRead != "" {
		t.Fatalf("order %+v", o)
	}
	// Exact to the unit: 1000 nanodollars is one unit, 1001 is two.
	for nano, want := range map[string]int64{"0.000001": 1, "0.000001001": 2} {
		m := &Model{ID: "m", Pricing: map[string]string{"prompt": "0", "completion": nano}}
		q, err := NewQuote(&Chat{MaxTokens: 1}, m)
		if err != nil || q.AmountUnits != want {
			t.Errorf("%s: %+v %v", nano, q, err)
		}
	}
	for _, p := range []string{"", "-1", "1e-7", "0.0000000001", "abc", "0x10"} {
		m := &Model{ID: "m", Pricing: map[string]string{"prompt": p, "completion": "0.000001"}}
		if _, err := NewQuote(&Chat{MaxTokens: 1}, m); err == nil {
			t.Errorf("price %q accepted", p)
		}
	}
	// A free model would be signed for nothing: refused.
	if _, err := NewQuote(&Chat{MaxTokens: 1}, &Model{ID: "m", Pricing: map[string]string{"prompt": "0", "completion": "0"}}); err == nil {
		t.Error("a quote of nothing")
	}
}
