package cli

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nvimq/shipyard/internal/api"
	"github.com/nvimq/shipyard/internal/client"
	"github.com/nvimq/shipyard/internal/state"
	"github.com/nvimq/shipyard/internal/store"
)

type clientFlags struct {
	server, token string
}

func (f *clientFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.server, "server", envOr("SHIPYARD_URL", "http://localhost:8080"), "shipyard API URL (env SHIPYARD_URL)")
	cmd.Flags().StringVar(&f.token, "token", "", "API token or OIDC JWT (default env SHIPYARD_TOKEN)")
}

func (f *clientFlags) client() *client.Client {
	token := f.token
	if token == "" {
		token = os.Getenv("SHIPYARD_TOKEN")
	}
	return client.New(f.server, token)
}

type waitFlags struct {
	wait    bool
	timeout time.Duration
	poll    time.Duration
}

func (f *waitFlags) register(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&f.wait, "wait", false, "follow the deployment and exit non-zero unless it succeeds")
	cmd.Flags().DurationVar(&f.timeout, "timeout", 30*time.Minute, "how long --wait waits (the deployment itself keeps running)")
	cmd.Flags().DurationVar(&f.poll, "poll", 2*time.Second, "poll interval for --wait")
}

// defaultIdempotencyKey makes CI retries of the same job safe: a network
// error after the server created the deployment does not create a second one.
// Re-running a GitLab job gets a new CI_JOB_ID and therefore a new deployment.
func defaultIdempotencyKey(kind, service, env string) string {
	if job := os.Getenv("CI_JOB_ID"); job != "" {
		return fmt.Sprintf("gitlab:%s:%s:%s:%s:%s", os.Getenv("CI_PROJECT_ID"), job, kind, service, env)
	}
	if run := os.Getenv("GITHUB_RUN_ID"); run != "" {
		return fmt.Sprintf("github:%s:%s:%s:%s:%s:%s", os.Getenv("GITHUB_REPOSITORY"), run, os.Getenv("GITHUB_RUN_ATTEMPT"), kind, service, env)
	}
	return ""
}

func newDeployCmd() *cobra.Command {
	var (
		cf                    clientFlags
		wf                    waitFlags
		service, env, version string
		key                   string
	)
	cmd := &cobra.Command{
		Use:   "deploy",
		Short: "Request a deployment (use --wait in CI)",
		Example: `  shipyard deploy --service hello --env stage --version 1.4.2 --wait
  SHIPYARD_URL=https://shipyard.internal shipyard deploy --service shop --env prod --version "$CI_COMMIT_TAG" --wait --timeout 20m`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if key == "" {
				key = defaultIdempotencyKey("deploy", service, env)
			}
			c := cf.client()
			d, created, err := c.Create(cmd.Context(), api.CreateRequest{Service: service, Environment: env, Version: version, IdempotencyKey: key})
			if err != nil {
				return exitWith(ExitError, "%w", err)
			}
			return follow(cmd, c, d, created, wf)
		},
	}
	cf.register(cmd)
	wf.register(cmd)
	cmd.Flags().StringVar(&service, "service", "", "service name")
	cmd.Flags().StringVar(&env, "env", "", "environment name")
	cmd.Flags().StringVar(&version, "version", "", "version to deploy (image tag, artifact version)")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "idempotency key (default derived from CI_JOB_ID / GITHUB_RUN_ID)")
	for _, f := range []string{"service", "env", "version"} {
		_ = cmd.MarkFlagRequired(f)
	}
	return cmd
}

func newRollbackCmd() *cobra.Command {
	var (
		cf                    clientFlags
		wf                    waitFlags
		service, env, version string
		key                   string
	)
	cmd := &cobra.Command{
		Use:   "rollback",
		Short: "Deploy the previous successful version again (or --version)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if key == "" {
				key = defaultIdempotencyKey("rollback", service, env)
			}
			c := cf.client()
			d, created, err := c.Rollback(cmd.Context(), api.CreateRequest{Service: service, Environment: env, Version: version, IdempotencyKey: key})
			if err != nil {
				return exitWith(ExitError, "%w", err)
			}
			return follow(cmd, c, d, created, wf)
		},
	}
	cf.register(cmd)
	wf.register(cmd)
	cmd.Flags().StringVar(&service, "service", "", "service name")
	cmd.Flags().StringVar(&env, "env", "", "environment name")
	cmd.Flags().StringVar(&version, "version", "", "version to roll back to (default: previous successful version)")
	cmd.Flags().StringVar(&key, "idempotency-key", "", "idempotency key")
	_ = cmd.MarkFlagRequired("service")
	_ = cmd.MarkFlagRequired("env")
	return cmd
}

// follow prints the created deployment and, with --wait, streams its audit
// trail until it finishes.
func follow(cmd *cobra.Command, c *client.Client, d store.Deployment, created bool, wf waitFlags) error {
	out := cmd.OutOrStdout()
	verb := "created"
	if !created {
		verb = "already exists (idempotency key matched)"
	}
	fmt.Fprintf(out, "deployment %s %s: %s %s → %s [%s]\n", d.ID, verb, d.Service, d.Version, d.Environment, d.Status)
	if d.AwaitingApproval() {
		fmt.Fprintf(out, "environment %s is protected: waiting for approval (shipyard approve %s)\n", d.Environment, d.ID)
	}
	if !wf.wait {
		return nil
	}

	ctx, cancel := context.WithTimeout(cmd.Context(), wf.timeout)
	defer cancel()
	ctx, stop := signalContext(ctx)
	defer stop()
	final, err := c.Wait(ctx, d.ID, wf.poll, func(e store.Event) { printEvent(out, e) })
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return exitWith(ExitTimeout, "stopped waiting for %s (status %s); the deployment continues: shipyard status %s", d.ID, final.Status, d.ID)
		}
		return exitWith(ExitError, "%w", err)
	}
	took := ""
	if final.StartedAt != nil && final.FinishedAt != nil {
		took = " in " + final.FinishedAt.Sub(*final.StartedAt).Round(time.Second).String()
	}
	fmt.Fprintf(out, "deployment %s %s%s\n", final.ID, final.Status, took)
	if final.Status != state.Succeeded {
		return exitWith(ExitFailed, "deployment %s ended %s: %s", final.ID, final.Status, final.Reason)
	}
	return nil
}

func printEvent(w io.Writer, e store.Event) {
	fmt.Fprintf(w, "  %s  %-8s %s\n", e.CreatedAt.Local().Format("15:04:05"), e.Type, e.Message)
}

func newStatusCmd() *cobra.Command {
	var (
		cf           clientFlags
		service, env string
		limit        int
		asJSON       bool
	)
	cmd := &cobra.Command{
		Use:   "status [deployment-id]",
		Short: "Show a deployment with its audit trail, or the service matrix and recent deployments",
		Args:  cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c := cf.client()
			out := cmd.OutOrStdout()
			ctx := cmd.Context()
			if len(args) == 1 {
				d, err := c.Get(ctx, args[0])
				if err != nil {
					return exitWith(ExitError, "%w", err)
				}
				evs, err := c.Events(ctx, d.ID, 0)
				if err != nil {
					return exitWith(ExitError, "%w", err)
				}
				if asJSON {
					return writeJSON(out, map[string]any{"deployment": d, "events": evs})
				}
				printDeployment(out, d)
				for _, e := range evs {
					printEvent(out, e)
				}
				return nil
			}

			services, err := c.Services(ctx)
			if err != nil {
				return exitWith(ExitError, "%w", err)
			}
			ds, err := c.List(ctx, service, env, limit)
			if err != nil {
				return exitWith(ExitError, "%w", err)
			}
			if asJSON {
				return writeJSON(out, map[string]any{"services": services, "deployments": ds})
			}
			tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "SERVICE\tENV\tTARGET\tCURRENT\tDEPLOYED")
			for _, s := range services {
				if (service != "" && s.Service != service) || (env != "" && s.Environment != env) {
					continue
				}
				cur, at := orDash(s.CurrentVersion), "-"
				if s.DeployedAt != nil {
					at = s.DeployedAt.Local().Format(time.DateTime)
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", s.Service, s.Environment, s.Target, cur, at)
			}
			fmt.Fprintln(tw)
			fmt.Fprintln(tw, "ID\tSERVICE\tENV\tVERSION\tKIND\tSTATUS\tREQUESTED BY\tCREATED")
			for _, d := range ds {
				status := string(d.Status)
				if d.AwaitingApproval() {
					status += " (awaiting approval)"
				}
				fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", d.ID[:8], d.Service, d.Environment, d.Version, d.Kind, status, d.RequestedBy, d.CreatedAt.Local().Format(time.DateTime))
			}
			return tw.Flush()
		},
	}
	cf.register(cmd)
	cmd.Flags().StringVar(&service, "service", "", "filter by service")
	cmd.Flags().StringVar(&env, "env", "", "filter by environment")
	cmd.Flags().IntVar(&limit, "limit", 20, "number of deployments to list")
	cmd.Flags().BoolVar(&asJSON, "json", false, "print JSON")
	return cmd
}

func printDeployment(w io.Writer, d store.Deployment) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	row := func(k, v string) {
		if v != "" {
			fmt.Fprintf(tw, "%s:\t%s\n", k, v)
		}
	}
	row("ID", d.ID)
	row("Service", d.Service)
	row("Environment", d.Environment)
	row("Version", d.Version)
	row("Kind", d.Kind)
	row("Status", string(d.Status))
	row("Reason", d.Reason)
	row("Previous", d.PreviousVersion)
	row("Requested by", d.RequestedBy)
	if d.ApprovalRequired {
		row("Approved by", orDash(d.ApprovedBy))
	}
	row("Attempts", fmt.Sprint(d.Attempts))
	row("Created", d.CreatedAt.Local().Format(time.DateTime))
	if d.FinishedAt != nil {
		row("Finished", d.FinishedAt.Local().Format(time.DateTime))
	}
	_ = tw.Flush()
	fmt.Fprintln(w, "Events:")
}

func newApproveCmd() *cobra.Command {
	var cf clientFlags
	cmd := &cobra.Command{
		Use:   "approve <deployment-id>",
		Short: "Approve a deployment to a protected environment (needs the approve role)",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			d, err := cf.client().Approve(cmd.Context(), args[0])
			if err != nil {
				return exitWith(ExitError, "%w", err)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "deployment %s approved by %s\n", d.ID, d.ApprovedBy)
			return nil
		},
	}
	cf.register(cmd)
	return cmd
}

func newCancelCmd() *cobra.Command {
	var cf clientFlags
	cmd := &cobra.Command{
		Use:   "cancel <deployment-id>",
		Short: "Cancel a pending deployment",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			d, err := cf.client().Cancel(cmd.Context(), args[0])
			if err != nil {
				return exitWith(ExitError, "%w", err)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "deployment %s %s\n", d.ID, d.Status)
			return nil
		},
	}
	cf.register(cmd)
	return cmd
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func orDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

func randomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "shp_" + hex.EncodeToString(b), nil
}
