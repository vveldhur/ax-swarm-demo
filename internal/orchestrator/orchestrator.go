package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	defaultTaskTimeout         = 3 * time.Minute
	defaultCleanupTimeout      = 30 * time.Second
	defaultPollInitialInterval = 500 * time.Millisecond
	defaultPollMaxInterval     = 10 * time.Second
	defaultPollMultiplier      = 2.0
	maxResourceNameLength      = 63
)

var (
	// ErrNoHypotheses is returned when Run is called with zero hypotheses.
	ErrNoHypotheses = errors.New("at least one hypothesis is required")
	// ErrNoWinningCandidate is returned when every hypothesis task fails.
	ErrNoWinningCandidate = errors.New("no hypothesis task succeeded")
	// ErrMissingWorkspace is returned when Config.Workspace is empty.
	ErrMissingWorkspace = errors.New("workspace name is required")

	invalidLabelChars = regexp.MustCompile(`[^a-z0-9-]+`)
	multiDash         = regexp.MustCompile(`-+`)
)

// Hypothesis describes a single candidate exploration task in the swarm.
type Hypothesis struct {
	// ID is a short identifier (e.g. "h1") incorporated into the AX Task name.
	ID string
	// Goal is the natural-language objective stored on Task.Spec.Goal.
	Goal string
	// Commands optionally overrides Config.WorkerCommands for this hypothesis.
	Commands []string
	// Env specifies additional non-secret environment variables for this task.
	Env []*v1alpha1.EnvVar
}

// Config configures a swarm orchestration run.
type Config struct {
	// RunID prefixes all Tasks created during the run. Defaults to a timestamped ID.
	RunID string
	// Atespace is the AX atespace for all Tasks. Defaults to v1alpha1.DefaultAtespace ("default").
	Atespace string
	// Workspace is the pre-warmed shared Workspace name bound by every Task.
	Workspace string
	// WorkspacePath optionally overrides the mount path inside the sandbox.
	// Leave empty to use the default "/workspace" and hit the pre-warmed snapshot.
	WorkspacePath string
	// Gateway optionally binds a Gateway for hypothesis Tasks. Leave empty for no external egress.
	Gateway string
	// VerifierGateway optionally binds a Gateway for the Verifier Task.
	// Leave empty (recommended) to keep the verifier network-isolated.
	VerifierGateway string
	// Profile optionally overrides the Workspace's compute profile.
	// Leave nil to inherit Workspace.Spec.Profile and boot from the pre-warmed snapshot.
	Profile *v1alpha1.Profile
	// WorkerCommands is the default argv executed by hypothesis Tasks.
	WorkerCommands []string
	// VerifierCommands is the argv executed by the isolated Verifier Task.
	VerifierCommands []string
	// Debug enables guest services (`ax ssh`) on hypothesis Tasks for human review.
	Debug bool
	// MaxConcurrency caps simultaneous hypothesis Tasks. Zero means all N run in parallel.
	MaxConcurrency int
	// TaskTimeout bounds how long to wait for each hypothesis Task to become Ready.
	TaskTimeout time.Duration
	// VerifierTimeout bounds how long to wait for the Verifier Task to become Ready.
	// Defaults to TaskTimeout.
	VerifierTimeout time.Duration
	// CleanupTimeout bounds loser Task deletion.
	CleanupTimeout time.Duration
	// PollInitialInterval is the initial delay between GetTask polls.
	PollInitialInterval time.Duration
	// PollMaxInterval is the upper cap on exponential backoff between GetTask polls.
	PollMaxInterval time.Duration
	// PollMultiplier scales the poll delay after each non-terminal GetTask response.
	PollMultiplier float64
}

func (c *Config) normalize() error {
	if strings.TrimSpace(c.Workspace) == "" {
		return ErrMissingWorkspace
	}
	if strings.TrimSpace(c.Atespace) == "" {
		c.Atespace = v1alpha1.DefaultAtespace
	}
	if strings.TrimSpace(c.RunID) == "" {
		c.RunID = fmt.Sprintf("swarm-%d", time.Now().UTC().Unix())
	}
	c.RunID = sanitizeLabel(c.RunID, 40)
	if c.RunID == "" {
		c.RunID = "swarm"
	}
	if c.TaskTimeout <= 0 {
		c.TaskTimeout = defaultTaskTimeout
	}
	if c.VerifierTimeout <= 0 {
		c.VerifierTimeout = c.TaskTimeout
	}
	if c.CleanupTimeout <= 0 {
		c.CleanupTimeout = defaultCleanupTimeout
	}
	if c.PollInitialInterval <= 0 {
		c.PollInitialInterval = defaultPollInitialInterval
	}
	if c.PollMaxInterval <= 0 {
		c.PollMaxInterval = defaultPollMaxInterval
	}
	if c.PollMaxInterval < c.PollInitialInterval {
		c.PollMaxInterval = c.PollInitialInterval
	}
	if c.PollMultiplier < 1.0 {
		c.PollMultiplier = defaultPollMultiplier
	}
	return nil
}

// CandidateResult records the outcome of a single hypothesis Task.
type CandidateResult struct {
	Hypothesis Hypothesis
	TaskName   string
	Created    bool
	Ready      bool
	Task       *v1alpha1.Task
	ActorUID   string
	Duration   time.Duration
	Err        error
}

// SwarmResult summarizes a completed swarm run.
type SwarmResult struct {
	RunID           string
	Atespace        string
	Candidates      []CandidateResult
	Winner          *CandidateResult
	VerifierTask    *v1alpha1.Task
	SuspendedWinner *v1alpha1.Task
	DeletedLosers   []string
	CleanupErrors   map[string]error
}

// CandidateSelector picks the winning candidate from the fan-out results.
type CandidateSelector func(candidates []CandidateResult) (*CandidateResult, error)

// SleepFunc pauses for d or returns early if ctx is canceled.
type SleepFunc func(ctx context.Context, d time.Duration) error

// Option customizes an Orchestrator.
type Option func(*Orchestrator)

// WithLogger sets the structured logger used by the Orchestrator.
func WithLogger(logger *slog.Logger) Option {
	return func(o *Orchestrator) {
		if logger != nil {
			o.logger = logger
		}
	}
}

// WithSelector sets a custom winner-selection strategy.
func WithSelector(selector CandidateSelector) Option {
	return func(o *Orchestrator) {
		if selector != nil {
			o.selector = selector
		}
	}
}

// WithSleepFunc overrides the sleep function used during exponential backoff polling.
func WithSleepFunc(fn SleepFunc) Option {
	return func(o *Orchestrator) {
		if fn != nil {
			o.sleep = fn
		}
	}
}

// Orchestrator coordinates parallel hypothesis Tasks, verification, suspension,
// and cleanup against an AX control plane.
type Orchestrator struct {
	client   v1alpha1.AXClient
	logger   *slog.Logger
	selector CandidateSelector
	sleep    SleepFunc
}

// New creates a new Orchestrator backed by the given AXClient.
func New(client v1alpha1.AXClient, opts ...Option) *Orchestrator {
	o := &Orchestrator{
		client:   client,
		logger:   slog.Default(),
		selector: DefaultSelector,
		sleep:    defaultSleep,
	}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

// DefaultSelector selects the fastest healthy candidate, breaking ties by slice order.
func DefaultSelector(candidates []CandidateResult) (*CandidateResult, error) {
	var bestIdx = -1
	for i := range candidates {
		c := candidates[i]
		if c.Err != nil || !c.Ready {
			continue
		}
		if bestIdx == -1 || c.Duration < candidates[bestIdx].Duration {
			bestIdx = i
		}
	}
	if bestIdx == -1 {
		return nil, ErrNoWinningCandidate
	}
	winner := candidates[bestIdx]
	return &winner, nil
}

// Run executes the full multi-agent swarm lifecycle:
//  1. Fan out N parallel hypothesis Tasks from the shared Workspace using errgroup.
//  2. Resume each Task and poll GetTask with timeout and exponential backoff.
//  3. Select the winning candidate (tolerating partial failures).
//  4. Spawn an isolated Verifier Task for the winning candidate.
//  5. Suspend the winning Task for human review and delete all losing Tasks.
func (o *Orchestrator) Run(ctx context.Context, cfg Config, hypotheses []Hypothesis) (*SwarmResult, error) {
	if len(hypotheses) == 0 {
		return nil, ErrNoHypotheses
	}
	if err := cfg.normalize(); err != nil {
		return nil, err
	}

	result := &SwarmResult{
		RunID:         cfg.RunID,
		Atespace:      cfg.Atespace,
		Candidates:    make([]CandidateResult, len(hypotheses)),
		CleanupErrors: make(map[string]error),
	}

	o.logger.Info("starting swarm fan-out",
		"run_id", cfg.RunID,
		"atespace", cfg.Atespace,
		"workspace", cfg.Workspace,
		"hypotheses", len(hypotheses),
	)

	// Phase 1: Fan out N parallel hypothesis Tasks using errgroup.
	// We record per-hypothesis errors in result.Candidates instead of returning
	// them to errgroup.WithContext so that one failing hypothesis does not cancel
	// its healthy siblings (partial failure resilience).
	var fanout errgroup.Group
	if cfg.MaxConcurrency > 0 {
		fanout.SetLimit(cfg.MaxConcurrency)
	}

	for i, h := range hypotheses {
		idx := i
		hyp := h
		if strings.TrimSpace(hyp.ID) == "" {
			hyp.ID = fmt.Sprintf("h%d", idx+1)
		}
		taskName := buildTaskName(cfg.RunID, hyp.ID)

		fanout.Go(func() error {
			result.Candidates[idx] = o.runHypothesis(ctx, cfg, hyp, taskName)
			return nil
		})
	}
	_ = fanout.Wait()

	// Phase 2: Select winner from surviving candidates.
	winner, err := o.selector(result.Candidates)
	if err != nil {
		// All hypotheses failed; clean up any tasks that were created.
		o.deleteTasks(ctx, cfg, collectTaskNames(result.Candidates, ""), result)
		errs := []error{err}
		for _, c := range result.Candidates {
			if c.Err != nil {
				errs = append(errs, fmt.Errorf("hypothesis %s (%s): %w", c.Hypothesis.ID, c.TaskName, c.Err))
			}
		}
		return result, errors.Join(errs...)
	}
	result.Winner = winner
	o.logger.Info("selected winning hypothesis",
		"run_id", cfg.RunID,
		"hypothesis", winner.Hypothesis.ID,
		"task", winner.TaskName,
		"actor_uid", winner.ActorUID,
		"duration", winner.Duration,
	)

	// Phase 3: Spawn an isolated Verifier Task for the winning candidate.
	verifierTask, verifyErr := o.runVerifier(ctx, cfg, winner)
	result.VerifierTask = verifierTask
	if verifyErr != nil {
		// Still clean up losing tasks so we don't leak sandboxes on verifier failure.
		o.deleteTasks(ctx, cfg, collectTaskNames(result.Candidates, winner.TaskName), result)
		return result, fmt.Errorf("verifier task failed: %w", verifyErr)
	}
	o.logger.Info("verifier task ready",
		"run_id", cfg.RunID,
		"verifier_task", verifierTask.GetMetadata().GetName(),
		"verifies", winner.TaskName,
	)

	// Phase 4: Suspend winning Task for human review.
	suspended, err := o.client.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{
		Atespace: cfg.Atespace,
		Name:     winner.TaskName,
	})
	if err != nil {
		o.deleteTasks(ctx, cfg, collectTaskNames(result.Candidates, winner.TaskName), result)
		return result, fmt.Errorf("suspending winning task %q: %w", winner.TaskName, err)
	}
	result.SuspendedWinner = suspended
	o.logger.Info("suspended winning task for human review",
		"run_id", cfg.RunID,
		"task", winner.TaskName,
		"state", v1alpha1.FormatTaskState(suspended),
	)

	// Phase 5: Delete losing hypothesis Tasks.
	loserNames := collectTaskNames(result.Candidates, winner.TaskName)
	o.deleteTasks(ctx, cfg, loserNames, result)

	if len(result.CleanupErrors) > 0 {
		var errs []error
		for name, delErr := range result.CleanupErrors {
			errs = append(errs, fmt.Errorf("deleting losing task %q: %w", name, delErr))
		}
		return result, errors.Join(errs...)
	}
	return result, nil
}

func (o *Orchestrator) runHypothesis(ctx context.Context, cfg Config, hyp Hypothesis, taskName string) CandidateResult {
	start := time.Now()
	res := CandidateResult{
		Hypothesis: hyp,
		TaskName:   taskName,
	}

	task, err := buildHypothesisTask(cfg, hyp, taskName)
	if err != nil {
		res.Err = fmt.Errorf("building task spec: %w", err)
		res.Duration = time.Since(start)
		return res
	}

	o.logger.Info("creating hypothesis task",
		"task", taskName,
		"hypothesis", hyp.ID,
		"workspace", cfg.Workspace,
	)
	if _, err := o.client.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task}); err != nil {
		res.Err = fmt.Errorf("CreateTask: %w", err)
		res.Duration = time.Since(start)
		o.logger.Warn("hypothesis task creation failed", "task", taskName, "error", err)
		return res
	}
	res.Created = true

	// AX creates Tasks in TASK_STATE_SUSPENDED; ResumeTask starts execution.
	if _, err := o.client.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{
		Atespace: cfg.Atespace,
		Name:     taskName,
	}); err != nil {
		res.Err = fmt.Errorf("ResumeTask: %w", err)
		res.Duration = time.Since(start)
		o.logger.Warn("hypothesis task resume failed", "task", taskName, "error", err)
		return res
	}

	polled, err := o.pollTaskUntilReady(ctx, cfg.Atespace, taskName, cfg.TaskTimeout, cfg.PollInitialInterval, cfg.PollMaxInterval, cfg.PollMultiplier)
	res.Duration = time.Since(start)
	res.Task = polled
	if polled != nil {
		res.ActorUID = polled.GetStatus().GetActorUid()
	}
	if err != nil {
		res.Err = err
		o.logger.Warn("hypothesis task failed", "task", taskName, "error", err)
		return res
	}

	res.Ready = true
	o.logger.Info("hypothesis task ready",
		"task", taskName,
		"hypothesis", hyp.ID,
		"actor_uid", res.ActorUID,
		"duration", res.Duration,
	)
	return res
}

func (o *Orchestrator) runVerifier(ctx context.Context, cfg Config, winner *CandidateResult) (*v1alpha1.Task, error) {
	verifierName := buildTaskName(cfg.RunID, "verifier")
	task, err := buildVerifierTask(cfg, winner, verifierName)
	if err != nil {
		return nil, fmt.Errorf("building verifier task spec: %w", err)
	}

	o.logger.Info("creating isolated verifier task",
		"verifier_task", verifierName,
		"winner_task", winner.TaskName,
		"gateway", cfg.VerifierGateway,
	)
	if _, err := o.client.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task}); err != nil {
		return nil, fmt.Errorf("CreateTask(%s): %w", verifierName, err)
	}

	if _, err := o.client.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{
		Atespace: cfg.Atespace,
		Name:     verifierName,
	}); err != nil {
		return nil, fmt.Errorf("ResumeTask(%s): %w", verifierName, err)
	}

	polled, err := o.pollTaskUntilReady(ctx, cfg.Atespace, verifierName, cfg.VerifierTimeout, cfg.PollInitialInterval, cfg.PollMaxInterval, cfg.PollMultiplier)
	if err != nil {
		return polled, fmt.Errorf("polling verifier %s: %w", verifierName, err)
	}
	return polled, nil
}

// pollTaskUntilReady polls GetTask with a bounded context timeout and exponential backoff
// until the task reaches Running with Ready=True, enters a terminal failure state, or times out.
func (o *Orchestrator) pollTaskUntilReady(
	ctx context.Context,
	atespace, name string,
	timeout, initialInterval, maxInterval time.Duration,
	multiplier float64,
) (*v1alpha1.Task, error) {
	pollCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	interval := initialInterval
	for {
		task, err := o.client.GetTask(pollCtx, &v1alpha1.GetTaskRequest{
			Atespace: atespace,
			Name:     name,
		})
		if err != nil {
			if pollCtx.Err() != nil {
				return nil, fmt.Errorf("waiting for task %q: %w", name, pollCtx.Err())
			}
			if !isRetryableRPCError(err) {
				return nil, fmt.Errorf("GetTask(%s): %w", name, err)
			}
			o.logger.Warn("transient GetTask error, retrying", "task", name, "error", err, "backoff", interval)
		} else {
			if ready, termErr := evaluateTaskStatus(task); ready {
				return task, nil
			} else if termErr != nil {
				return task, termErr
			}
		}

		if err := o.sleep(pollCtx, interval); err != nil {
			return task, fmt.Errorf("waiting for task %q: %w", name, err)
		}

		next := time.Duration(float64(interval) * multiplier)
		if next <= interval {
			next = interval * 2
		}
		if next > maxInterval {
			next = maxInterval
		}
		interval = next
	}
}

func (o *Orchestrator) deleteTasks(ctx context.Context, cfg Config, names []string, result *SwarmResult) {
	if len(names) == 0 {
		return
	}
	// Allow cleanup to finish within CleanupTimeout even if the caller context was canceled.
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.CleanupTimeout)
	defer cancel()

	var (
		mu sync.Mutex
		g  errgroup.Group
	)
	for _, name := range names {
		taskName := name
		g.Go(func() error {
			o.logger.Info("deleting losing task", "task", taskName, "atespace", cfg.Atespace)
			_, err := o.client.DeleteTask(cleanupCtx, &v1alpha1.DeleteTaskRequest{
				Atespace: cfg.Atespace,
				Name:     taskName,
			})
			mu.Lock()
			defer mu.Unlock()
			if err != nil && status.Code(err) != codes.NotFound {
				result.CleanupErrors[taskName] = err
				o.logger.Warn("failed to delete losing task", "task", taskName, "error", err)
				return nil
			}
			result.DeletedLosers = append(result.DeletedLosers, taskName)
			return nil
		})
	}
	_ = g.Wait()
	sort.Strings(result.DeletedLosers)
}

// evaluateTaskStatus inspects the GetTask response using AX's TaskStatus.State
// and TaskStatus.Conditions fields.
func evaluateTaskStatus(task *v1alpha1.Task) (ready bool, terminalErr error) {
	if task == nil {
		return false, nil
	}
	name := task.GetMetadata().GetName()
	if task.GetMetadata().GetDeleteTime() != nil {
		return false, fmt.Errorf("task %q is terminating", name)
	}

	st := task.GetStatus()
	state := st.GetState()
	readyCond := findCondition(st.GetConditions(), v1alpha1.ConditionReady)
	wsCond := findCondition(st.GetConditions(), v1alpha1.ConditionWorkspaceReady)

	switch state {
	case v1alpha1.TaskState_TASK_STATE_CRASHED:
		msg := conditionDetail(readyCond, "sandbox crashed")
		return false, fmt.Errorf("task %q crashed: %s", name, msg)
	case v1alpha1.TaskState_TASK_STATE_DELETING:
		return false, fmt.Errorf("task %q is being deleted", name)
	}

	if readyCond != nil && readyCond.GetReason() == v1alpha1.ReasonActorNotFound {
		return false, fmt.Errorf("task %q actor not found: %s", name, readyCond.GetMessage())
	}
	if wsCond != nil && wsCond.GetStatus() == "False" && wsCond.GetReason() == v1alpha1.WorkspaceReasonSetupFailed {
		return false, fmt.Errorf("task %q workspace setup failed: %s", name, wsCond.GetMessage())
	}

	if state == v1alpha1.TaskState_TASK_STATE_RUNNING && readyCond != nil && readyCond.GetStatus() == "True" {
		return true, nil
	}
	return false, nil
}

func findCondition(conds []*v1alpha1.Condition, condType string) *v1alpha1.Condition {
	for _, c := range conds {
		if c.GetType() == condType {
			return c
		}
	}
	return nil
}

func conditionDetail(c *v1alpha1.Condition, fallback string) string {
	if c == nil {
		return fallback
	}
	if c.GetMessage() != "" {
		return c.GetMessage()
	}
	if c.GetReason() != "" {
		return c.GetReason()
	}
	return fallback
}

func isRetryableRPCError(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.Aborted, codes.ResourceExhausted, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

func buildHypothesisTask(cfg Config, hyp Hypothesis, taskName string) (*v1alpha1.Task, error) {
	cmds := hyp.Commands
	if len(cmds) == 0 {
		cmds = cfg.WorkerCommands
	}
	env := make([]*v1alpha1.EnvVar, 0, len(hyp.Env)+3)
	env = append(env,
		&v1alpha1.EnvVar{Name: "SWARM_RUN_ID", Value: cfg.RunID},
		&v1alpha1.EnvVar{Name: "SWARM_ROLE", Value: "hypothesis"},
		&v1alpha1.EnvVar{Name: "SWARM_HYPOTHESIS_ID", Value: hyp.ID},
	)
	env = append(env, hyp.Env...)

	runnerCfg, err := structpb.NewStruct(map[string]any{
		"run_id":        cfg.RunID,
		"role":          "hypothesis",
		"hypothesis_id": hyp.ID,
		"goal":          hyp.Goal,
	})
	if err != nil {
		return nil, err
	}

	spec := &v1alpha1.TaskSpec{
		Profile:  cfg.Profile,
		Commands: slices.Clone(cmds),
		Env:      env,
		Workspace: &v1alpha1.WorkspaceRef{
			Name: cfg.Workspace,
			Path: cfg.WorkspacePath,
		},
		Debug:     cfg.Debug,
		Config:    runnerCfg,
		SessionId: cfg.RunID,
	}
	if hyp.Goal != "" {
		spec.Goal = &v1alpha1.Goal{Text: hyp.Goal}
	}
	if cfg.Gateway != "" {
		spec.Gateway = &v1alpha1.GatewayRef{Name: cfg.Gateway}
	}

	return &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     taskName,
			Atespace: cfg.Atespace,
			Labels: map[string]string{
				"swarm.ax.io/run":        cfg.RunID,
				"swarm.ax.io/role":       "hypothesis",
				"swarm.ax.io/hypothesis": sanitizeLabel(hyp.ID, 63),
			},
		},
		Spec: spec,
	}, nil
}

func buildVerifierTask(cfg Config, winner *CandidateResult, taskName string) (*v1alpha1.Task, error) {
	goalText := fmt.Sprintf("Verify winning candidate %s (hypothesis %s): %s",
		winner.TaskName, winner.Hypothesis.ID, winner.Hypothesis.Goal)

	runnerCfg, err := structpb.NewStruct(map[string]any{
		"run_id":            cfg.RunID,
		"role":              "verifier",
		"winner_task":       winner.TaskName,
		"winner_hypothesis": winner.Hypothesis.ID,
		"winner_actor_uid":  winner.ActorUID,
		"winner_goal":       winner.Hypothesis.Goal,
	})
	if err != nil {
		return nil, err
	}

	spec := &v1alpha1.TaskSpec{
		Profile:  cfg.Profile,
		Commands: slices.Clone(cfg.VerifierCommands),
		Env: []*v1alpha1.EnvVar{
			{Name: "SWARM_RUN_ID", Value: cfg.RunID},
			{Name: "SWARM_ROLE", Value: "verifier"},
			{Name: "SWARM_WINNER_TASK", Value: winner.TaskName},
			{Name: "SWARM_WINNER_HYPOTHESIS", Value: winner.Hypothesis.ID},
			{Name: "SWARM_WINNER_ACTOR_UID", Value: winner.ActorUID},
		},
		Workspace: &v1alpha1.WorkspaceRef{
			Name: cfg.Workspace,
			Path: cfg.WorkspacePath,
		},
		// Keep verifier isolated: guest debug services disabled and no external
		// network Gateway unless VerifierGateway is explicitly configured.
		Debug:     false,
		Config:    runnerCfg,
		Goal:      &v1alpha1.Goal{Text: goalText},
		SessionId: cfg.RunID,
	}
	if cfg.VerifierGateway != "" {
		spec.Gateway = &v1alpha1.GatewayRef{Name: cfg.VerifierGateway}
	}

	return &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     taskName,
			Atespace: cfg.Atespace,
			Labels: map[string]string{
				"swarm.ax.io/run":      cfg.RunID,
				"swarm.ax.io/role":     "verifier",
				"swarm.ax.io/verifies": winner.TaskName,
			},
		},
		Spec: spec,
	}, nil
}

func collectTaskNames(candidates []CandidateResult, exclude string) []string {
	var names []string
	for _, c := range candidates {
		if !c.Created || c.TaskName == "" || c.TaskName == exclude {
			continue
		}
		names = append(names, c.TaskName)
	}
	return names
}

func buildTaskName(runID, suffix string) string {
	cleanSuffix := sanitizeLabel(suffix, 20)
	if cleanSuffix == "" {
		cleanSuffix = "task"
	}
	maxPrefix := maxResourceNameLength - len(cleanSuffix) - 1
	cleanPrefix := sanitizeLabel(runID, maxPrefix)
	if cleanPrefix == "" {
		cleanPrefix = "swarm"
	}
	return cleanPrefix + "-" + cleanSuffix
}

func sanitizeLabel(s string, maxLen int) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = invalidLabelChars.ReplaceAllString(s, "-")
	s = multiDash.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if maxLen > 0 && len(s) > maxLen {
		s = strings.TrimRight(s[:maxLen], "-")
	}
	return s
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
