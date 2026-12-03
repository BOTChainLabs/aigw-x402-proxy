// Command x402-proxy is the AI Gateway's pay-per-request entry: x402
// payments through AgentPay in front of the gateway, in the same CVM. See
// package proxy and README.md.
package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/BOTChainLabs/aigw-x402-proxy/internal/proxy"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := proxy.LoadConfig()
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	results, err := proxy.NewResults(cfg.ResultsDir, cfg.ResultTTL)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go results.RunSweep(ctx, time.Minute, logger)
	control := proxy.NewControl(cfg.ControlURL, cfg.ControlToken, logger)
	gateway := proxy.NewGateway(cfg.GatewayURL, cfg.GatewayHost, cfg.GatewayKey)
	// Result reports outlive the signal: the answers that finish during the
	// shutdown are reported too, or their orders would be refunded in full.
	reports, stopReports := context.WithCancel(context.Background())
	defer stopReports()
	// Without AgentPay's settings, paid calls answer 503 and nothing is
	// charged.
	var pay proxy.Payer
	if cfg.Payments() {
		if pay, err = proxy.NewAgentPay(cfg, control, results, logger); err != nil {
			return err
		}
	}
	srv := &http.Server{Addr: cfg.Listen, Handler: proxy.NewServer(reports, cfg, control, gateway, pay, logger).Handler(),
		// Bodies are at most X402_MAX_BODY_BYTES; answers stream for as long
		// as the model writes, so there is no write timeout.
		ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute}
	errs := make(chan error, 1)
	go func() {
		logger.Info("listening", "addr", cfg.Listen, "gateway", cfg.GatewayURL.String(), "gateway_host", cfg.GatewayHost,
			"results", cfg.ResultsDir, "result_ttl", cfg.ResultTTL.String(), "payments", cfg.Payments(),
			"agentpay", cfg.AgentPayURL, "agentpay_service", cfg.AgentPayServiceID, "max_output_tokens", cfg.MaxOutputTokens)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
	}()
	select {
	case <-ctx.Done():
	case err := <-errs:
		return err
	}
	// Answers in progress get 25 s to finish, then their reports 10 s to
	// reach the control plane (the compose gives the container 40 s). An
	// answer cut short is reported as interrupted and charged by its usage;
	// a report that does not get through leaves its order to be refunded in
	// full.
	sctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	err = srv.Shutdown(sctx)
	if !control.Wait(10 * time.Second) {
		logger.Error("x402: shutting down with result reports still pending")
	}
	return err
}
