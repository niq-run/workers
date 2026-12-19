// Command niq-workspace runs niq's built-in workspace worker as a standalone
// remote process that dials a niq gateway bus with an issued credential.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/niq-run/workers/go/workspace"
)

// Injected at build time via -ldflags -X main.version.
var version = "dev"

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := workspace.RunCLI(ctx, os.Args[1:], os.Stdout, os.Stderr, version); err != nil {
		fmt.Fprintln(os.Stderr, "niq-workspace:", err)
		os.Exit(1)
	}
}
