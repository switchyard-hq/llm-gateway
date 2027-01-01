// Command mock-llm serves the mock LLM provider (internal/mock/llm) on its
// own, so a whole Switchyard stack can run with no provider API key: the
// switchyard-platform repo's compose.mock-llm.yaml points the gateway's mock-llm
// profile at it. It is test infrastructure, not part of the product.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/switchyard-hq/llm-gateway/internal/mock/llm"
)

const (
	defaultPort       = 8090
	readHeaderTimeout = 5 * time.Second
	shutdownTimeout   = 5 * time.Second
)

var errUnexpectedArgs = errors.New("unexpected arguments")

// options are the command line flags.
type options struct {
	port   int
	config llm.Config
}

func main() {
	os.Exit(exitCode())
}

// exitCode runs the mock until SIGINT or SIGTERM: 0 after a clean stop.
func exitCode() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(ctx, os.Args[1:], logger); err != nil {
		logger.Error("mock-llm stopped", slog.Any("error", err))
		return 1
	}
	return 0
}

// run parses args, listens on the port they name and serves until ctx ends.
func run(ctx context.Context, args []string, logger *slog.Logger) error {
	parsed, err := parseOptions(args, io.Discard)
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", ":"+strconv.Itoa(parsed.port))
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	logger.Info("listening", slog.String("addr", listener.Addr().String()))
	return serve(ctx, listener, parsed.config)
}

// parseOptions reads the flags; usage and flag errors go to output.
func parseOptions(args []string, output io.Writer) (options, error) {
	flags := flag.NewFlagSet("mock-llm", flag.ContinueOnError)
	flags.SetOutput(output)
	parsed := options{}
	flags.IntVar(&parsed.port, "port", defaultPort, "the port to serve on")
	flags.StringVar(&parsed.config.Reply, "reply", llm.DefaultReply, "the answer to every request without tools")
	flags.DurationVar(&parsed.config.ChunkDelay, "chunk-delay", 0, "the pause between streamed chunks")
	if err := flags.Parse(args); err != nil {
		return options{}, fmt.Errorf("parse flags: %w", err)
	}
	if flags.NArg() > 0 {
		return options{}, fmt.Errorf("%w: %v", errUnexpectedArgs, flags.Args())
	}
	return parsed, nil
}

// serve answers on listener until ctx ends, then shuts down gracefully.
func serve(ctx context.Context, listener net.Listener, config llm.Config) error {
	server := &http.Server{
		Handler:           llm.NewServer(config).Handler(),
		ReadHeaderTimeout: readHeaderTimeout,
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err := <-served:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shut down: %w", err)
	}
	return nil
}
