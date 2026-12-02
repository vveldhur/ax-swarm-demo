package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	axclient "github.com/google/ax/client"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/vveldhur/ax-swarm-demo/internal/orchestrator"
)

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ", ")
}

func (s *stringSliceFlag) Set(val string) error {
	trimmed := strings.TrimSpace(val)
	if trimmed != "" {
		*s = append(*s, trimmed)
	}
	return nil
}

func main() {
	var (
		serverURL       = flag.String("server", "", "Direct ax-server URL (optional; otherwise resolved via kubeconfig/AX_SERVER)")
		kubeContext     = flag.String("context", "", "Kubeconfig context to dial (e.g. ax-local; defaults to active context)")
		systemNamespace = flag.String("namespace", "", "Kubernetes namespace where AX is installed (defaults to ax-system)")
		atespace        = flag.String("atespace", v1alpha1.DefaultAtespace, "AX atespace for swarm Tasks")
		workspace       = flag.String("workspace", "swarm-workspace", "Shared pre-warmed Workspace name")
		workspacePath   = flag.String("workspace-path", "", "Optional workspace mount path inside sandbox (empty uses /workspace snapshot)")
		gateway         = flag.String("gateway", "", "Optional Gateway name for hypothesis Tasks (empty = no external egress)")
		verifierGateway = flag.String("verifier-gateway", "", "Optional Gateway name for Verifier Task (empty = network-isolated)")
		image           = flag.String("image", "", "Optional digest-pinned image override (omit to inherit Workspace profile)")
		runID           = flag.String("run-id", "", "Prefix for generated Task names (defaults to swarm-<unix>)")
		workerCmd       = flag.String("worker-cmd", `echo "[$SWARM_ROLE:$SWARM_HYPOTHESIS_ID] working in $AX_WORKSPACE"`, "Shell command executed via sh -c in each hypothesis Task")
		verifierCmd     = flag.String("verifier-cmd", `echo "[$SWARM_ROLE] verifying winner $SWARM_WINNER_TASK ($SWARM_WINNER_HYPOTHESIS)"`, "Shell command executed via sh -c in the isolated Verifier Task")
		concurrency     = flag.Int("concurrency", 0, "Max parallel hypothesis Tasks (0 = all in parallel)")
		taskTimeout     = flag.Duration("timeout", 3*time.Minute, "Per-task readiness poll timeout")
		pollInitial     = flag.Duration("poll-initial", 500*time.Millisecond, "Initial GetTask backoff interval")
		pollMax         = flag.Duration("poll-max", 10*time.Second, "Maximum GetTask backoff interval")
		debug           = flag.Bool("debug", true, "Enable spec.debug on hypothesis Tasks so reviewers can run ax ssh")
		hypothesesFlag  stringSliceFlag
	)
	flag.Var(&hypothesesFlag, "hypothesis", "Hypothesis goal to explore (repeatable; defaults to 3 sample hypotheses)")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, conn, err := axclient.Dial(ctx, axclient.Options{
		ServerURL: *serverURL,
		Context:   *kubeContext,
		Namespace: *systemNamespace,
		FromEnv:   true,
	})
	if err != nil {
		logger.Error("failed to dial ax-server", "error", err)
		os.Exit(1)
	}
	defer func() {
		if closeErr := conn.Close(); closeErr != nil {
			logger.Warn("closing gRPC connection", "error", closeErr)
		}
	}()

	hypotheses := buildHypotheses(hypothesesFlag)

	cfg := orchestrator.Config{
		RunID:               *runID,
		Atespace:            *atespace,
		Workspace:           *workspace,
		WorkspacePath:       *workspacePath,
		Gateway:             *gateway,
		VerifierGateway:     *verifierGateway,
		WorkerCommands:      []string{"sh", "-c", *workerCmd},
		VerifierCommands:    []string{"sh", "-c", *verifierCmd},
		Debug:               *debug,
		MaxConcurrency:      *concurrency,
		TaskTimeout:         *taskTimeout,
		PollInitialInterval: *pollInitial,
		PollMaxInterval:     *pollMax,
	}
	if strings.TrimSpace(*image) != "" {
		cfg.Profile = &v1alpha1.Profile{Image: strings.TrimSpace(*image)}
	}

	orch := orchestrator.New(client, orchestrator.WithLogger(logger))
	res, err := orch.Run(ctx, cfg, hypotheses)
	if res != nil {
		printSummary(res)
	}
	if err != nil {
		logger.Error("swarm run failed", "error", err)
		os.Exit(1)
	}
}

func buildHypotheses(raw []string) []orchestrator.Hypothesis {
	if len(raw) == 0 {
		raw = []string{
			"Hypothesis 1: fix root cause via minimal targeted patch",
			"Hypothesis 2: refactor affected module with defensive guards",
			"Hypothesis 3: add regression tests and validate edge cases",
		}
	}
	out := make([]orchestrator.Hypothesis, 0, len(raw))
	for i, goal := range raw {
		out = append(out, orchestrator.Hypothesis{
			ID:   fmt.Sprintf("h%d", i+1),
			Goal: goal,
		})
	}
	return out
}

func printSummary(res *orchestrator.SwarmResult) {
	fmt.Printf("\n=== Swarm Run %s (atespace=%s) ===\n", res.RunID, res.Atespace)
	for _, c := range res.Candidates {
		state := "FAILED"
		detail := ""
		if c.Err != nil {
			detail = c.Err.Error()
		} else if c.Ready {
			state = "READY"
			detail = fmt.Sprintf("actor_uid=%s duration=%s", c.ActorUID, c.Duration.Round(time.Millisecond))
		}
		fmt.Printf("  - %-28s [%s] %s\n", c.TaskName, state, detail)
	}
	if res.Winner != nil {
		fmt.Printf("\nWinner:    %s (hypothesis=%s)\n", res.Winner.TaskName, res.Winner.Hypothesis.ID)
	}
	if res.VerifierTask != nil {
		fmt.Printf("Verifier:  %s (state=%s)\n", res.VerifierTask.GetMetadata().GetName(), v1alpha1.FormatTaskState(res.VerifierTask))
	}
	if res.SuspendedWinner != nil {
		fmt.Printf("Suspended: %s (state=%s)\n", res.SuspendedWinner.GetMetadata().GetName(), v1alpha1.FormatTaskState(res.SuspendedWinner))
		fmt.Printf("\nNext steps for human review:\n")
		fmt.Printf("  ax describe task %s -a %s\n", res.Winner.TaskName, res.Atespace)
		fmt.Printf("  ax resume task %s -a %s\n", res.Winner.TaskName, res.Atespace)
		fmt.Printf("  ax ssh %s -a %s\n", res.Winner.TaskName, res.Atespace)
	}
	if len(res.DeletedLosers) > 0 {
		fmt.Printf("\nDeleted losing tasks: %s\n", strings.Join(res.DeletedLosers, ", "))
	}
	if len(res.CleanupErrors) > 0 {
		fmt.Printf("\nCleanup errors:\n")
		for name, err := range res.CleanupErrors {
			fmt.Printf("  - %s: %v\n", name, err)
		}
	}
}
