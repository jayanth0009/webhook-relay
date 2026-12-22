// Command webhookd receives signed webhooks, stores them, and forwards them to
// one target with retries until they are delivered or run out of attempts.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jayanth0009/webhook-relay/internal/deliver"
	"github.com/jayanth0009/webhook-relay/internal/server"
	"github.com/jayanth0009/webhook-relay/internal/store"
)

func main() {
	addr := flag.String("addr", ":8080", "address to listen on")
	dir := flag.String("dir", "./data", "directory for the event logs")
	target := flag.String("target", "", "URL that accepted webhooks are forwarded to")
	secret := flag.String("secret", os.Getenv("WEBHOOK_SECRET"), "HMAC secret shared with the sender (or WEBHOOK_SECRET)")
	maxAttempts := flag.Int("max-attempts", 5, "delivery attempts before an event is dead")
	tolerance := flag.Duration("tolerance", 5*time.Minute, "how old a signed timestamp may be")
	interval := flag.Duration("interval", 500*time.Millisecond, "how often to look for due deliveries")
	flag.Parse()

	logger := log.New(os.Stdout, "", log.LstdFlags|log.Lmicroseconds)

	if *target == "" {
		logger.Fatal("-target is required: webhooks have to go somewhere")
	}
	if *secret == "" {
		logger.Fatal("-secret or WEBHOOK_SECRET is required: an unsigned endpoint is not a webhook endpoint")
	}

	events, err := store.Open(*dir, *maxAttempts)
	if err != nil {
		logger.Fatalf("could not open the store: %v", err)
	}
	defer events.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	deliverer := &deliver.Deliverer{
		Store:    events,
		Client:   &http.Client{Timeout: 10 * time.Second},
		Target:   *target,
		Interval: *interval,
		Batch:    10,
		Log:      logger,
	}
	go deliverer.Run(ctx)

	handler := (&server.Server{
		Store:     events,
		Secret:    *secret,
		Tolerance: *tolerance,
		Target:    *target,
		Log:       logger,
	}).Handler()

	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		logger.Printf("listening on %s, forwarding to %s, %d attempts before dead", *addr, *target, *maxAttempts)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatalf("server failed: %v", err)
		}
	}()

	<-ctx.Done()
	logger.Print("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Printf("shutdown: %v", err)
	}
}
