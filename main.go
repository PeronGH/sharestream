package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	"github.com/PeronGH/sharestream/internal/app"
)

func main() {
	if err := app.Main(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}

		fmt.Fprintf(os.Stderr, "sharestream: %v\n", err)
		os.Exit(1)
	}
}
