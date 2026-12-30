// Command hookdemo plays the other two roles of a webhook system, to try the
// relay out and to measure it.
//
//	hookdemo receive  verify and print incoming webhooks
//	hookdemo load     publish events, receive them and report the results
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/eric861129/Golang-Project/webhook"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "hookdemo:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "receive":
			return receive(ctx, args[1:])
		case "load":
			return load(ctx, args[1:])
		}
	}
	return fmt.Errorf("usage: hookdemo receive|load [flags]")
}

func receive(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("receive", flag.ExitOnError)
	addr := flags.String("addr", ":8090", "address to listen on")
	secretText := flags.String("secret", os.Getenv("HOOKDEMO_SECRET"), "signing secret; empty skips the verification")
	status := flags.Int("status", http.StatusOK, "status code to answer with, to try out retries")
	_ = flags.Parse(args) // ExitOnError

	var secret webhook.Secret
	if *secretText != "" {
		var err error
		if secret, err = webhook.ParseSecret(*secretText); err != nil {
			return err
		}
	}
	server := &http.Server{
		Addr:              *addr,
		ReadHeaderTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
			if err != nil {
				http.Error(w, "cannot read body", http.StatusBadRequest)
				return
			}
			verdict := "not checked"
			if !secret.IsZero() {
				verdict = "valid"
				if err := webhook.Verify(r.Header, secret, time.Now(), webhook.DefaultTolerance, body); err != nil {
					verdict = err.Error()
				}
			}
			fmt.Printf("%s  id=%s  signature=%s  %q\n",
				time.Now().Format(time.TimeOnly), r.Header.Get(webhook.HeaderID), verdict, body)
			w.WriteHeader(*status)
		}),
	}
	context.AfterFunc(ctx, func() { _ = server.Close() })
	fmt.Println("receiving on", *addr)
	if err := server.ListenAndServe(); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}
