package app

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"

	"github.com/PeronGH/sharestream/internal/sharestream"
)

type Config struct {
	Listen string
}

func Main(args []string, stdin io.Reader, _ io.Writer, stderr io.Writer) error {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}

		return fmt.Errorf("parse flags: %w", err)
	}

	logger := log.New(stderr, "", 0)
	server := sharestream.NewServer(stdin, logger)

	logger.Printf("listening on http://%s", cfg.Listen)

	httpServer := &http.Server{
		Addr:    cfg.Listen,
		Handler: server,
	}

	return httpServer.ListenAndServe()
}

func parseFlags(args []string, stderr io.Writer) (Config, error) {
	cfg := Config{
		Listen: "0.0.0.0:8080",
	}

	fs := flag.NewFlagSet("sharestream", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&cfg.Listen, "listen", cfg.Listen, "HTTP listen address in host:port form.")
	fs.Usage = func() {
		fmt.Fprintf(stderr, "Usage: %s [flags]\n\n", fs.Name())
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return Config{}, err
	}

	if fs.NArg() != 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(fs.Args(), " "))
	}

	if _, _, err := net.SplitHostPort(cfg.Listen); err != nil {
		return Config{}, fmt.Errorf("--listen must be host:port: %w", err)
	}

	return cfg, nil
}
