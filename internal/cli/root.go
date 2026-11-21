// Package cli wires the shipyard subcommands.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/spf13/cobra"
)

// Exit codes of client commands, documented for CI scripts.
const (
	ExitOK      = 0
	ExitFailed  = 1 // deployment failed, rolled back or was cancelled
	ExitError   = 2 // usage, auth or API error
	ExitTimeout = 3 // --wait timed out; the deployment keeps running
)

// ExitError carries a process exit code through cobra.
type exitError struct {
	code int
	err  error
}

func (e *exitError) Error() string { return e.err.Error() }

func exitWith(code int, format string, args ...any) error {
	return &exitError{code: code, err: fmt.Errorf(format, args...)}
}

// Execute runs the CLI and returns the process exit code.
func Execute(ctx context.Context, version string, args []string, stdout, stderr io.Writer) int {
	root := NewRoot(version, stdout, stderr)
	root.SetArgs(args)
	err := root.ExecuteContext(ctx)
	if err == nil {
		return ExitOK
	}
	fmt.Fprintln(stderr, "error:", err)
	var e *exitError
	if errors.As(err, &e) {
		return e.code
	}
	return ExitError
}

// NewRoot builds the command tree.
func NewRoot(version string, stdout, stderr io.Writer) *cobra.Command {
	root := &cobra.Command{
		Use:   "shipyard",
		Short: "Deployment orchestrator: one API to deploy services to Kubernetes (Helm) and VMs/Windows hosts (Ansible)",
		Long: `shipyard deploys services to heterogeneous targets with a durable state machine,
per-(service, environment) locking, idempotent requests, Prometheus health gates
and automatic rollback.

Server side:  shipyard migrate | server | worker  (--config shipyard.yaml)
Client side:  shipyard deploy | status | rollback | approve | cancel  (SHIPYARD_URL, SHIPYARD_TOKEN)`,
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       version,
	}
	root.SetOut(stdout)
	root.SetErr(stderr)

	root.AddCommand(
		newServerCmd(),
		newWorkerCmd(),
		newMigrateCmd(),
		newDeployCmd(),
		newRollbackCmd(),
		newStatusCmd(),
		newApproveCmd(),
		newCancelCmd(),
		newHashTokenCmd(),
	)
	return root
}

// newLogger returns a JSON logger; level from SHIPYARD_LOG_LEVEL (debug|info|warn|error).
func newLogger(w io.Writer) *slog.Logger {
	var level slog.Level
	if err := level.UnmarshalText([]byte(strings.ToLower(os.Getenv("SHIPYARD_LOG_LEVEL")))); err != nil {
		level = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level}))
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
