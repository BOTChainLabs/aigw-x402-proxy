# aigw-x402-proxy

The AI Gateway's pay-per-request entry: agents pay for each chat completion
with x402 through AgentPay, with no account or API key. The proxy runs in the
gateway's Phala CVM, behind its own domain, and calls the gateway inside the
CVM. Design: "AI Gateway 接入 AgentPay 实施方案 v0.2".

```
agent ──HTTPS──▶ dstack-ingress ──▶ x402-proxy ──▶ private-ai-gateway ──▶ TEE models
                  (paid domain)        │  ▲               │
                                       │  │ prices        │ usage
                                       ▼  │               ▼
                         AgentPay    control plane (orders, settlement, refunds)
```

## A call

1. `POST /v1/chat/completions`. The proxy checks the request (text messages
   only, no tools, `n` 1, `max_tokens` within the model's limit, body at most
   `X402_MAX_BODY_BYTES`) and reads the model's prices from the control plane
   (`GET /models/{id}?tee=true`). It refuses anything else before a payment:
   400, 404 for a model the TEE host does not serve, 413, or 503 when prices
   cannot be read.
2. It quotes the most the call can cost: input bound = body bytes + 256,
   output bound = `max_tokens` (1024 when unset; `max_tokens` and
   `max_completion_tokens` become one `max_tokens`, the smaller), amount =
   ceil((input bound × input price + output bound × output price) × 10^6)
   USDT base units. The client pays that through x402.
3. Paid, the proxy calls the gateway with the x402 account's key and
   `Host: GATEWAY_HOST` (the gateway's TEE-only domain: only verified TEE
   upstreams serve it). A JSON answer is returned whole; a stream is passed on
   as it comes. The answer is kept on the results volume for retries of the
   same order.
4. It reports the outcome to the control plane: the gateway's request id,
   `ok`, `error` (the gateway answered an error, or could not be reached) or
   `interrupted` (the stream was cut short). The control plane charges the
   usage the gateway reported, at the quoted prices, and refunds the rest.

The payment step (AgentPay's provider SDK: the 402 quote, settlement, the
order recorded with the control plane before settling, fulfilment results)
is the `Payer` hook; until it is wired, `POST /v1/chat/completions` answers
503 and nothing is charged.

Also served, as the gateway serves them on its TEE-only host, without
credentials: `GET /v1/models`, `/v1/aci/attestation`, `/v1/aci/sessions`,
`/v1/aci/sessions/{id}`. `GET /v1/aci/receipts/{id}` serves the gateway's
receipt of a call this proxy made in the last hour (the gateway gives
receipts only to the calling key); any other id is not found.

## Configuration

| Variable | Default | |
|---|---|---|
| `LISTEN_ADDR` | `:8080` (`0.0.0.0:8080` in the image) | Inside the CVM only; the ingress forwards the paid domain here. |
| `GATEWAY_URL` | `http://private-ai-gateway:8086` | The gateway, inside the CVM. |
| `GATEWAY_HOST` | `aigw-gateway.botchain.ai` | The Host every gateway call carries: the gateway's TEE-only domain. |
| `X402_GATEWAY_API_KEY` | required | Secret: the API key of the control plane's x402 account (`X402_ACCOUNT_ID`). |
| `CONTROL_URL`, `CONTROL_TOKEN` | required | The control plane, as the gateway calls it. |
| `X402_RESULTS_DIR` | `/data/results` | The results volume, on the CVM's encrypted disk. |
| `X402_RESULT_TTL` | `1h` | How long answers are kept for retries (at least `1m`). |
| `X402_MAX_BODY_BYTES` | `1048576` | Largest request body. |
| `X402_DEFAULT_MAX_TOKENS` | `1024` | Output bound of a request that sets none; the control plane's `OUTPUT_RESERVE_TOKENS`. |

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
