// Command shipyard is a deployment orchestrator: API server, worker,
// migrations and CLI client in one binary.
package main

import (
	"context"
	"os"

	"github.com/nvimq/shipyard/internal/cli"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	os.Exit(cli.Execute(context.Background(), version, os.Args[1:], os.Stdout, os.Stderr))
}
