FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/x402-proxy ./cmd/x402-proxy \
 && mkdir -p /out/data/results

FROM alpine:3.22
# Links the ghcr package to the repository.
LABEL org.opencontainers.image.source=https://github.com/BOTChainLabs/aigw-x402-proxy
RUN apk add --no-cache ca-certificates
COPY --from=build /out/x402-proxy /usr/local/bin/x402-proxy
# The results volume mounts here: owned by the proxy's user, so a new named
# volume starts with that owner, and readable by it only.
COPY --from=build --chown=65532:65532 --chmod=0700 /out/data/results /data/results
ENV LISTEN_ADDR=0.0.0.0:8080 X402_RESULTS_DIR=/data/results
EXPOSE 8080
# Unprivileged: the proxy needs no root, and binds a port above 1024.
USER 65532:65532
CMD ["x402-proxy"]
