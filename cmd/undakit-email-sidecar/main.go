// Command undakit-email-sidecar runs the private email delivery sidecar.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	maildelivery "github.com/senumi-systems/undakit-engine/internal/email"
	emailsidecar "github.com/senumi-systems/undakit-engine/sidecars/email"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	config, smtpConfig, err := emailsidecar.ConfigFromEnv()
	if err != nil {
		return err
	}
	sender := maildelivery.NewSender(smtpConfig)
	if !sender.Configured() {
		return errors.New("email sidecar SMTP sender is not configured")
	}
	server, err := emailsidecar.New(config, sender)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return server.ListenAndServe(ctx)
}
