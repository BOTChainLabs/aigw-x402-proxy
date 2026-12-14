package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// Chat is a chat completion request, checked for x402: what its quote needs,
// and the body to send the gateway.
type Chat struct {
	Model  string
	Stream bool
	// MaxTokens is the request's output bound: what it set (the smaller of
	// max_tokens and max_completion_tokens), or the default.
	MaxTokens int64
	// Body is the request as the gateway gets it: the client's, with its
	// output bound written under param alone.
	Body []byte
	// bounded: the client set the output bound.
	bounded bool
	// param is the field the bound is written in: max_tokens, or the
	// model's max_tokens_param (UseParam).
	param string
}

// badRequest is a request refused before any payment: a 400 with its message.
type badRequest string

func (e badRequest) Error() string { return string(e) }

// refused are the request fields x402 does not sell in its first round
// (实施方案 v0.2, 五): tools, and audio out. Images, audio and files in are
// refused in the messages. logprobs multiply an answer's size (top_logprobs
// 20: some 1.5 KB a token), past what the output bound and the provider
// SDK's result limit assume.
var refused = []string{"tools", "tool_choice", "functions", "function_call", "audio", "logprobs", "top_logprobs"}

// ParseChat checks a request body: text messages only, one choice, and an
// output bound, defaultMax when it sets none. The model's own limit is
// checked by Chat.Fit.
func ParseChat(body []byte, defaultMax int64) (*Chat, error) {
	var req map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&req); err != nil || req == nil {
		return nil, badRequest("the body is not a JSON object")
	}
	c := &Chat{}
	if err := json.Unmarshal(req["model"], &c.Model); err != nil || !validModel(c.Model) {
		return nil, badRequest("model is required: a model id")
	}
	if raw, ok := req["stream"]; ok && !isNull(raw) {
		if err := json.Unmarshal(raw, &c.Stream); err != nil {
			return nil, badRequest("stream must be true or false")
		}
	}
	for _, f := range refused {
		if raw, ok := req[f]; ok && !isNull(raw) {
			return nil, badRequest(f + " is not supported for pay-per-request calls")
		}
	}
	if raw, ok := req["n"]; ok && !isNull(raw) {
		var n int64
		if err := json.Unmarshal(raw, &n); err != nil || n != 1 {
			return nil, badRequest("n must be 1")
		}
	}
	if raw, ok := req["modalities"]; ok && !isNull(raw) {
		var m []string
		if err := json.Unmarshal(raw, &m); err != nil || len(m) != 1 || m[0] != "text" {
			return nil, badRequest(`modalities may only be ["text"]`)
		}
	}
	if err := checkMessages(req["messages"]); err != nil {
		return nil, err
	}
	var bound int64
	for _, f := range []string{"max_tokens", "max_completion_tokens"} {
		raw, ok := req[f]
		if !ok || isNull(raw) {
			continue
		}
		var n int64
		if err := json.Unmarshal(raw, &n); err != nil || n < 1 {
			return nil, badRequest(f + " must be a positive integer")
		}
		if bound == 0 || n < bound {
			bound = n
		}
	}
	c.bounded = bound != 0
	if bound == 0 {
		bound = defaultMax
	}
	c.MaxTokens, c.param = bound, "max_tokens"
	// One bound, as max_tokens: upstreams then cannot read a larger one.
	delete(req, "max_completion_tokens")
	req["max_tokens"] = json.RawMessage(fmt.Sprint(bound))
	var err error
	if c.Body, err = json.Marshal(req); err != nil {
		return nil, badRequest("the body could not be re-encoded")
	}
	return c, nil
}

// UseParam writes the bound under the model's max_tokens_param, such as
// max_completion_tokens for OpenAI's newer models, which refuse max_tokens;
// empty means max_tokens. Call it before the bounds: the body grows by the
// longer name.
func (c *Chat) UseParam(param string) error {
	if param == "" {
		param = "max_tokens"
	}
	if param == c.param {
		return nil
	}
	c.param = param
	return c.setMaxTokens()
}

// Verify sets the request's provider.aci_verified for its model. A TEE
// model gets true, whatever the client sent (under any spelling), so the
// gateway serves it only from TEE upstreams it has verified: x402 sold only
// TEE models on a TEE-only host before, and keeps that guarantee for them. A
// model that is not a TEE model is refused with aci_verified true, which the
// control plane would refuse after the payment. The provider object, if
// any, must be an object; it is re-encoded, so it reaches the gateway
// without duplicate keys.
func (c *Chat) Verify(tee bool) error {
	var req map[string]json.RawMessage
	if err := json.Unmarshal(c.Body, &req); err != nil {
		return err
	}
	raw, ok := req["provider"]
	if (!ok || isNull(raw)) && !tee {
		return nil
	}
	prov := map[string]json.RawMessage{}
	if ok && !isNull(raw) {
		if err := json.Unmarshal(raw, &prov); err != nil || prov == nil {
			return badRequest("provider must be an object")
		}
	}
	for k, v := range prov {
		if !strings.EqualFold(k, "aci_verified") {
			continue
		}
		var on *bool
		if err := json.Unmarshal(v, &on); err != nil {
			return badRequest("provider.aci_verified must be true or false")
		}
		if tee {
			delete(prov, k)
		} else if on != nil && *on {
			return badRequest("remove provider.aci_verified: " + c.Model + " is not a TEE model")
		}
	}
	if tee {
		prov["aci_verified"] = json.RawMessage("true")
	}
	b, err := json.Marshal(prov)
	if err != nil {
		return badRequest("provider could not be re-encoded")
	}
	req["provider"] = b
	if c.Body, err = json.Marshal(req); err != nil {
		return badRequest("the body could not be re-encoded")
	}
	return nil
}

// Fit checks the request against the model's output limit (0: none known).
// A request that set no bound is given the default, or the model's limit
// when that is lower.
func (c *Chat) Fit(maxOutput int64) error {
	if maxOutput <= 0 || c.MaxTokens <= maxOutput {
		return nil
	}
	if c.bounded {
		return badRequest(fmt.Sprintf("%s is above this model's limit of %d", c.param, maxOutput))
	}
	c.MaxTokens = maxOutput
	return c.setMaxTokens()
}

func (c *Chat) setMaxTokens() error {
	var req map[string]json.RawMessage
	dec := json.NewDecoder(bytes.NewReader(c.Body))
	if err := dec.Decode(&req); err != nil {
		return err
	}
	delete(req, "max_tokens")
	delete(req, "max_completion_tokens")
	req[c.param] = json.RawMessage(fmt.Sprint(c.MaxTokens))
	var err error
	c.Body, err = json.Marshal(req)
	return err
}

// checkMessages accepts a non-empty list of messages whose content is text:
// a string, or parts of type "text". Images, audio and files are refused:
// the input bound is only proven for text.
func checkMessages(raw json.RawMessage) error {
	var msgs []map[string]json.RawMessage
	if err := json.Unmarshal(raw, &msgs); err != nil || len(msgs) == 0 {
		return badRequest("messages is required: a list of messages")
	}
	for i, m := range msgs {
		if m == nil {
			return badRequest(fmt.Sprintf("messages[%d] is not an object", i))
		}
		if raw, ok := m["tool_calls"]; ok && !isNull(raw) {
			return badRequest("tool calls are not supported for pay-per-request calls")
		}
		content, ok := m["content"]
		if !ok || isNull(content) {
			continue
		}
		var s string
		if json.Unmarshal(content, &s) == nil {
			continue
		}
		// Parts are read with their exact keys, as the gateway and the
		// upstreams read them: decoded into a struct, Go would match "Type"
		// to type too, and pass an image part that also says "Type":"text".
		// A part holds type and text and nothing else.
		var parts []map[string]json.RawMessage
		if err := json.Unmarshal(content, &parts); err != nil {
			return badRequest(fmt.Sprintf("messages[%d].content must be text", i))
		}
		for _, p := range parts {
			var typ, text string
			if len(p) != 2 || json.Unmarshal(p["type"], &typ) != nil || typ != "text" ||
				json.Unmarshal(p["text"], &text) != nil || isNull(p["text"]) {
				return badRequest(fmt.Sprintf("messages[%d].content may only hold text parts", i))
			}
		}
	}
	return nil
}

func isNull(raw json.RawMessage) bool { return len(raw) == 0 || string(bytes.TrimSpace(raw)) == "null" }

// validModel accepts catalog-like ids: letters, digits and . _ - / :, at most
// 128 bytes. The id goes into the control plane's URL path.
func validModel(id string) bool {
	if id == "" || len(id) > 128 || strings.Contains(id, "..") || strings.HasPrefix(id, "/") {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("._-/:", c)) {
			return false
		}
	}
	return true
}
