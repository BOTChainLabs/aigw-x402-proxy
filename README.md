# aigw-x402-proxy

The AI Gateway's pay-per-request entry: agents pay for each chat completion
with x402 through AgentPay, with no account or API key. The proxy runs in the
gateway's Phala CVM, behind its own domain, and calls the gateway inside the
CVM. Design: "AI Gateway 接入 AgentPay 实施方案 v0.2".

```
agent ──HTTPS──▶ dstack-ingress ──▶ x402-proxy ──▶ private-ai-gateway ──▶ models
                  (paid domain)        │  ▲               │
                                       │  │ prices        │ usage
                                       ▼  │               ▼
                         AgentPay    control plane (orders, settlement, refunds)
```

## A call

1. `POST /v1/chat/completions`. The proxy checks the request (text messages
   only, no tools, no `logprobs`/`top_logprobs`, `n` 1, the output bound within the model's limit,
   `X402_MAX_OUTPUT_TOKENS` and the context left after the input bound
   below, body at most `X402_MAX_BODY_BYTES`) and reads the model's prices
   and limits from the control plane (`GET /models/{id}`), and whether it is
   a TEE model (`tee`; a control plane that does not send it lists only TEE
   models). A TEE model's request gets `provider.aci_verified: true`, the
   client's own value replaced, so the gateway serves it only from TEE
   upstreams it has verified; a normal model's is refused with
   `aci_verified: true`. It refuses anything else before a payment: 400
   (including a `provider` that is not an object), 404 for a model the
   gateway does not serve or whose output is not text (embedding and
   decision models), 413, or 503 when prices cannot be read.
2. It quotes the most the call can cost: input bound = the forwarded body's
   bytes + 256,
   output bound = `max_completion_tokens` (1024 when unset; a client's
   `max_tokens` is taken too, and the two become one bound, the smaller,
   sent as `max_completion_tokens` for every model: OpenAI's current name,
   which its newer models require and every upstream we sell takes), amount =
   ceil((input bound × input price + output bound × output price) × 10^6)
   USDT base units. Without `PAYMENT-SIGNATURE`, the answer is 402 with
   AgentPay's quote for that amount (`PAYMENT-REQUIRED`).
3. With a payment (`PAYMENT-SIGNATURE` and `X-AgentPay-Quote-Id`): signed for
   another amount than the request costs now (the prices changed), 409 and
   nothing is taken. Else AgentPay prepares the order, the proxy records it
   with the control plane (`POST /x402/orders`; if that fails, no charge:
   503 to send the same payment again, or 409 `order_refused`, not to, when
   the control plane refuses the order), and only then AgentPay settles it. Still settling: 202 with
   `Retry-After`, to send the same payment again.
4. Paid, the proxy claims the order with the control plane (once per order:
   409 if it was answered or refunded in full before) and calls the gateway
   with the x402 account's key and `Host: GATEWAY_HOST` (the gateway's
   domain). A JSON answer is
   returned whole, with `PAYMENT-RESPONSE`; a stream is passed on as it comes.
   The answer is kept on the results volume, AgentPay gets its SHA-256 (never
   the answer), and the same payment sent again gets the kept answer.
5. It reports the outcome to the control plane: the gateway's request id,
   `ok`, `error` (the gateway answered an error, or could not be reached, or
   the provider SDK would not keep the answer: its lease lost, past its 8 MB
   result limit) or `interrupted` (the stream was cut short). The control plane charges the
   usage the gateway reported, at the quoted prices, and refunds the rest.

The payment step is AgentPay's provider SDK (`agentpay-provider-go`, dynamic
quotes and hash-only fulfilment). Without the `AGENTPAY_*` settings,
`POST /v1/chat/completions` answers 503 and nothing is charged.

Streams: the SDK sends `200`, the event-stream headers and `PAYMENT-RESPONSE`
before the gateway answers, so a stream carries no `X-Receipt-Id` (its
receipt is fetched by the answer's `id`, below), and an error after that
(the gateway's, or the payment step's) ends the stream as a
`data: {"error":…}` event, with no `[DONE]`. The stream's `[DONE]` is written
once AgentPay has the hash. A stream the gateway breaks off ends with an
`upstream_error` event.

Also served, as the gateway serves them on its host, without
credentials: `GET /v1/models`, `/v1/aci/attestation`, `/v1/aci/sessions`,
`/v1/aci/sessions/{id}`. `GET /v1/aci/receipts/{id}` serves the gateway's
receipt of a call this proxy made in the last hour, by its receipt id
(`X-Receipt-Id`) or by the answer's `id` (`req_…`, a stream's only handle);
the gateway gives receipts only to the calling key, so any other id is not
found.

`GET /v1/x402/orders/{payment_order_id}` is the payer's order query, by the
order id in `PAYMENT-RESPONSE` (or the 202): the status (`CREATED`, `PAID`,
`SETTLED`, `CLOSED`, `NEEDS_REVIEW`), the amount signed (`paid_units`) and,
once settled, the charge (`charged_units`), the refund (`refund_units`) and
the usage charged for, in the asset's base units as decimal strings (null
until fixed); `refund` is the refund's progress (`PENDING` … `CONFIRMED`,
`FAILED`) and its transaction, once Credits has it. The order id is a random
UUID only the payer gets, so it is the credential, as receipt ids are. 404:
no such order; 503: the control plane (or Credits) could not be read.

Payment errors carry AgentPay's codes as AgentPay names them
(`QUOTE_EXPIRED`, `AGENTPAY_UNAVAILABLE`, …), which its payers act on; the
proxy's own are lower case (`price_changed`, `order_closed`).

Browsers: the AgentPay developer platform's pages (`https://agentpay.bohr.life`,
`https://agentpay.botchain.ai`) may make a paid call. Their preflight
(`OPTIONS`) is answered 204 (`POST`; `Content-Type`, `PAYMENT-SIGNATURE`,
`X-AgentPay-Quote-Id`), and each answer to them carries their origin in
`Access-Control-Allow-Origin` and exposes `PAYMENT-REQUIRED`,
`PAYMENT-RESPONSE` and `Retry-After`. Other origins get no CORS headers from
the proxy.

## Configuration

| Variable | Default | |
|---|---|---|
| `LISTEN_ADDR` | `:8080` (`0.0.0.0:8080` in the image) | Inside the CVM only; the ingress forwards the paid domain here. |
| `GATEWAY_URL` | `http://private-ai-gateway:8086` | The gateway, inside the CVM. |
| `GATEWAY_HOST` | `aigw-gateway.botchain.ai` | The Host every gateway call carries: the gateway's domain. |
| `X402_GATEWAY_API_KEY` | required | Secret: the API key of the control plane's x402 account (`X402_ACCOUNT_ID`). |
| `CONTROL_URL`, `CONTROL_TOKEN` | required | The control plane, as the gateway calls it. |
| `X402_RESULTS_DIR` | `/data/results` | The results volume, on the CVM's encrypted disk. |
| `X402_RESULT_TTL` | `1h` | How long answers are kept for retries (at least `1m`). |
| `X402_MAX_BODY_BYTES` | `1048576` | Largest request body (at most 2 MiB, the SDK's binding limit). |
| `X402_DEFAULT_MAX_TOKENS` | `1024` | Output bound of a request that sets none; the control plane's `OUTPUT_RESERVE_TOKENS`. |
| `X402_MAX_OUTPUT_TOKENS` | `16384` | Highest output bound (at most `32768`): an answer must fit the SDK's 8 MB result limit, a stream's events included. |
| `AGENTPAY_BASE_URL` | unset | AgentPay's API. All three `AGENTPAY_*` or none (payments off: 503). |
| `AGENTPAY_SERVICE_ID` | unset | The AgentPay service of the paid chat completions (per-request pricing, DIGEST fulfilment). |
| `AGENTPAY_PROVIDER_API_KEY` | unset | Secret: the provider project's API key. |

## Privacy

Prompts and answers stay in the CVM. The control plane gets the model, the
token bounds, the prices, the order id and the gateway's request id; logs
carry order ids, statuses and timings, never request or answer content, keys
or payment signatures. Answers on the results volume are deleted after
`X402_RESULT_TTL`.

## Development

```
go test -race ./...
docker build -t aigw-x402-proxy .
```

## Release

Push a tag `vX.Y.Z`: the `image` workflow tests, builds and pushes
`ghcr.io/botchainlabs/aigw-x402-proxy:vX.Y.Z`, and prints the image's digest
in its summary. The gateway's compose (ai-gateway, `deploy/gateway`) pins
that digest; a new digest is a new CVM release.

The CVM pulls without credentials, so the package must be public: after the
first push, in the package's settings, change its visibility to public.
