package orchestrator

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

type mockAXClient struct {
	v1alpha1.AXClient

	mu sync.Mutex

	created   map[string]*v1alpha1.Task
	resumed   []string
	suspended []string
	deleted   []string
	pollCount map[string]int

	onCreate  func(ctx context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error)
	onResume  func(ctx context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error)
	onGet     func(ctx context.Context, req *v1alpha1.GetTaskRequest, attempt int) (*v1alpha1.Task, error)
	onSuspend func(ctx context.Context, req *v1alpha1.SuspendTaskRequest) (*v1alpha1.Task, error)
	onDelete  func(ctx context.Context, req *v1alpha1.DeleteTaskRequest) (*emptypb.Empty, error)
}

var _ v1alpha1.AXClient = (*mockAXClient)(nil)

func newMockAXClient() *mockAXClient {
	return &mockAXClient{
		created:   make(map[string]*v1alpha1.Task),
		pollCount: make(map[string]int),
	}
}

func (m *mockAXClient) CreateTask(ctx context.Context, in *v1alpha1.CreateTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	if m.onCreate != nil {
		task, err := m.onCreate(ctx, in)
		if err != nil {
			return nil, err
		}
		m.mu.Lock()
		m.created[in.GetTask().GetMetadata().GetName()] = proto.Clone(in.GetTask()).(*v1alpha1.Task)
		m.mu.Unlock()
		return task, nil
	}
	task := proto.Clone(in.GetTask()).(*v1alpha1.Task)
	task.Status = &v1alpha1.TaskStatus{
		State: v1alpha1.TaskState_TASK_STATE_SUSPENDED,
		Conditions: []*v1alpha1.Condition{
			{Type: v1alpha1.ConditionReady, Status: "False", Reason: v1alpha1.ReasonSuspended},
		},
	}
	m.mu.Lock()
	m.created[task.GetMetadata().GetName()] = proto.Clone(task).(*v1alpha1.Task)
	m.mu.Unlock()
	return task, nil
}

func (m *mockAXClient) ResumeTask(ctx context.Context, in *v1alpha1.ResumeTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	m.mu.Lock()
	m.resumed = append(m.resumed, in.GetName())
	m.mu.Unlock()

	if m.onResume != nil {
		return m.onResume(ctx, in)
	}
	return &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: in.GetName(), Atespace: in.GetAtespace()},
		Status:   &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_RESUMING},
	}, nil
}

func (m *mockAXClient) GetTask(ctx context.Context, in *v1alpha1.GetTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	m.mu.Lock()
	m.pollCount[in.GetName()]++
	attempt := m.pollCount[in.GetName()]
	m.mu.Unlock()

	if m.onGet != nil {
		return m.onGet(ctx, in, attempt)
	}
	return readyTask(in.GetAtespace(), in.GetName(), "uid-"+in.GetName()), nil
}

func (m *mockAXClient) SuspendTask(ctx context.Context, in *v1alpha1.SuspendTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	m.mu.Lock()
	m.suspended = append(m.suspended, in.GetName())
	m.mu.Unlock()

	if m.onSuspend != nil {
		return m.onSuspend(ctx, in)
	}
	return &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: in.GetName(), Atespace: in.GetAtespace()},
		Status: &v1alpha1.TaskStatus{
			State: v1alpha1.TaskState_TASK_STATE_SUSPENDED,
			Conditions: []*v1alpha1.Condition{
				{Type: v1alpha1.ConditionReady, Status: "False", Reason: v1alpha1.ReasonSuspended},
			},
		},
	}, nil
}

func (m *mockAXClient) DeleteTask(ctx context.Context, in *v1alpha1.DeleteTaskRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	m.mu.Lock()
	m.deleted = append(m.deleted, in.GetName())
	m.mu.Unlock()

	if m.onDelete != nil {
		return m.onDelete(ctx, in)
	}
	return &emptypb.Empty{}, nil
}

func readyTask(atespace, name, actorUID string) *v1alpha1.Task {
	return &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata:   &v1alpha1.ObjectMeta{Name: name, Atespace: atespace},
		Status: &v1alpha1.TaskStatus{
			Actor:    name,
			ActorUid: actorUID,
			State:    v1alpha1.TaskState_TASK_STATE_RUNNING,
			Conditions: []*v1alpha1.Condition{
				{Type: v1alpha1.ConditionWorkspaceReady, Status: "True", Reason: v1alpha1.ReasonSetupComplete},
				{Type: v1alpha1.ConditionReady, Status: "True", Reason: v1alpha1.ReasonTaskRunning},
			},
		},
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRun_FanOutVerifySuspendAndCleanup(t *testing.T) {
	mock := newMockAXClient()

	// Confirm all 3 hypotheses start in parallel before any finishes.
	var inFlight atomic.Int32
	allStarted := make(chan struct{})
	var closeOnce sync.Once

	mock.onCreate = func(_ context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error) {
		name := req.GetTask().GetMetadata().GetName()
		if name != "run1-verifier" {
			if inFlight.Add(1) == 3 {
				closeOnce.Do(func() { close(allStarted) })
			}
			select {
			case <-allStarted:
			case <-time.After(2 * time.Second):
				t.Errorf("timed out waiting for parallel fan-out; task=%s", name)
			}
		}
		return req.GetTask(), nil
	}

	// Simulate realistic AX status transitions before reaching Running+Ready.
	mock.onGet = func(_ context.Context, req *v1alpha1.GetTaskRequest, attempt int) (*v1alpha1.Task, error) {
		switch req.GetName() {
		case "run1-h1":
			if attempt == 1 {
				return &v1alpha1.Task{
					Metadata: &v1alpha1.ObjectMeta{Name: req.GetName(), Atespace: req.GetAtespace()},
					Status: &v1alpha1.TaskStatus{
						State: v1alpha1.TaskState_TASK_STATE_RESUMING,
						Conditions: []*v1alpha1.Condition{
							{Type: v1alpha1.ConditionReady, Status: "False", Reason: v1alpha1.ReasonResuming},
						},
					},
				}, nil
			}
			if attempt == 2 {
				return &v1alpha1.Task{
					Metadata: &v1alpha1.ObjectMeta{Name: req.GetName(), Atespace: req.GetAtespace()},
					Status: &v1alpha1.TaskStatus{
						State: v1alpha1.TaskState_TASK_STATE_RUNNING,
						Conditions: []*v1alpha1.Condition{
							{Type: v1alpha1.ConditionWorkspaceReady, Status: "False", Reason: v1alpha1.ReasonInitializing},
							{Type: v1alpha1.ConditionReady, Status: "False", Reason: v1alpha1.ReasonWorkspaceInitializing},
						},
					},
				}, nil
			}
		case "run1-h2", "run1-h3":
			if attempt == 1 {
				return &v1alpha1.Task{
					Metadata: &v1alpha1.ObjectMeta{Name: req.GetName(), Atespace: req.GetAtespace()},
					Status:   &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_RESUMING},
				}, nil
			}
		}
		return readyTask(req.GetAtespace(), req.GetName(), "actor-"+req.GetName()), nil
	}

	var sleepMu sync.Mutex
	var sleeps []time.Duration
	orch := New(mock,
		WithLogger(discardLogger()),
		WithSelector(func(candidates []CandidateResult) (*CandidateResult, error) {
			// Deterministically choose h2 as winner to verify suspend/cleanup behavior.
			for i := range candidates {
				if candidates[i].Hypothesis.ID == "h2" && candidates[i].Ready {
					w := candidates[i]
					return &w, nil
				}
			}
			return nil, ErrNoWinningCandidate
		}),
		WithSleepFunc(func(_ context.Context, d time.Duration) error {
			sleepMu.Lock()
			sleeps = append(sleeps, d)
			sleepMu.Unlock()
			return nil
		}),
	)

	cfg := Config{
		RunID:               "run1",
		Atespace:            "team-a",
		Workspace:           "shared-ws",
		Gateway:             "agent-egress",
		WorkerCommands:      []string{"sh", "-c", "echo work"},
		VerifierCommands:    []string{"sh", "-c", "echo verify"},
		Debug:               true,
		TaskTimeout:         5 * time.Second,
		PollInitialInterval: 10 * time.Millisecond,
		PollMaxInterval:     25 * time.Millisecond,
		PollMultiplier:      2.0,
	}
	hyps := []Hypothesis{
		{ID: "h1", Goal: "try approach 1"},
		{ID: "h2", Goal: "try approach 2"},
		{ID: "h3", Goal: "try approach 3"},
	}

	res, err := orch.Run(context.Background(), cfg, hyps)
	if err != nil {
		t.Fatalf("Run() unexpected error: %v", err)
	}

	// Verify all 3 hypotheses + 1 verifier were created from the shared workspace.
	if len(mock.created) != 4 {
		t.Fatalf("expected 4 created tasks, got %d", len(mock.created))
	}
	for _, id := range []string{"run1-h1", "run1-h2", "run1-h3"} {
		task := mock.created[id]
		if task == nil {
			t.Fatalf("missing created hypothesis task %s", id)
		}
		if got := task.GetSpec().GetWorkspace().GetName(); got != "shared-ws" {
			t.Errorf("task %s workspace = %q, want %q", id, got, "shared-ws")
		}
		if got := task.GetSpec().GetGateway().GetName(); got != "agent-egress" {
			t.Errorf("task %s gateway = %q, want %q", id, got, "agent-egress")
		}
		if !task.GetSpec().GetDebug() {
			t.Errorf("task %s debug = false, want true", id)
		}
	}

	// Verify isolated Verifier Task has shared workspace, NO gateway, and debug=false.
	verifier := mock.created["run1-verifier"]
	if verifier == nil {
		t.Fatal("expected run1-verifier task to be created")
	}
	if verifier.GetSpec().GetGateway() != nil {
		t.Errorf("expected verifier task to be network-isolated (nil gateway), got %v", verifier.GetSpec().GetGateway())
	}
	if verifier.GetSpec().GetDebug() {
		t.Errorf("expected verifier task debug=false, got true")
	}
	if got := verifier.GetSpec().GetWorkspace().GetName(); got != "shared-ws" {
		t.Errorf("verifier workspace = %q, want %q", got, "shared-ws")
	}
	if !hasEnv(verifier.GetSpec().GetEnv(), "SWARM_WINNER_TASK", "run1-h2") {
		t.Errorf("verifier missing SWARM_WINNER_TASK=run1-h2 env")
	}

	// Verify winner was suspended.
	if res.Winner == nil || res.Winner.TaskName != "run1-h2" {
		t.Fatalf("winner = %+v, want run1-h2", res.Winner)
	}
	if !slices.Equal(mock.suspended, []string{"run1-h2"}) {
		t.Errorf("suspended tasks = %v, want [run1-h2]", mock.suspended)
	}
	if res.SuspendedWinner.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Errorf("suspended winner state = %v, want TASK_STATE_SUSPENDED", res.SuspendedWinner.GetStatus().GetState())
	}

	// Verify losing tasks were deleted and winner was NOT deleted.
	wantDeleted := []string{"run1-h1", "run1-h3"}
	if !slices.Equal(res.DeletedLosers, wantDeleted) {
		t.Errorf("DeletedLosers = %v, want %v", res.DeletedLosers, wantDeleted)
	}
	if slices.Contains(mock.deleted, "run1-h2") {
		t.Errorf("winner run1-h2 must not be deleted; deleted=%v", mock.deleted)
	}
	if len(sleeps) == 0 {
		t.Errorf("expected exponential backoff sleeps to be recorded")
	}
}

func TestRun_PartialFailureHandling(t *testing.T) {
	mock := newMockAXClient()

	// h1 fails CreateTask; h2 crashes while polling; h3 succeeds.
	mock.onCreate = func(_ context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error) {
		if req.GetTask().GetMetadata().GetName() == "pf-h1" {
			return nil, status.Error(codes.ResourceExhausted, "no free workers available")
		}
		return req.GetTask(), nil
	}
	mock.onGet = func(_ context.Context, req *v1alpha1.GetTaskRequest, _ int) (*v1alpha1.Task, error) {
		if req.GetName() == "pf-h2" {
			return &v1alpha1.Task{
				Metadata: &v1alpha1.ObjectMeta{Name: req.GetName(), Atespace: req.GetAtespace()},
				Status: &v1alpha1.TaskStatus{
					State: v1alpha1.TaskState_TASK_STATE_CRASHED,
					Conditions: []*v1alpha1.Condition{
						{
							Type:    v1alpha1.ConditionReady,
							Status:  "False",
							Reason:  v1alpha1.ReasonSandboxCrashed,
							Message: "OOMKilled",
						},
					},
				},
			}, nil
		}
		return readyTask(req.GetAtespace(), req.GetName(), "uid-"+req.GetName()), nil
	}

	orch := New(mock,
		WithLogger(discardLogger()),
		WithSleepFunc(func(_ context.Context, _ time.Duration) error { return nil }),
	)

	res, err := orch.Run(context.Background(), Config{
		RunID:     "pf",
		Workspace: "shared-ws",
	}, []Hypothesis{
		{ID: "h1", Goal: "fails create"},
		{ID: "h2", Goal: "crashes"},
		{ID: "h3", Goal: "succeeds"},
	})
	if err != nil {
		t.Fatalf("Run() should survive partial failure, got error: %v", err)
	}

	if res.Winner == nil || res.Winner.TaskName != "pf-h3" {
		t.Fatalf("winner = %+v, want pf-h3", res.Winner)
	}
	if res.Candidates[0].Err == nil {
		t.Errorf("expected candidate h1 error, got nil")
	}
	if res.Candidates[1].Err == nil {
		t.Errorf("expected candidate h2 crash error, got nil")
	}
	if !res.Candidates[2].Ready || res.Candidates[2].Err != nil {
		t.Errorf("expected candidate h3 ready without error, got %+v", res.Candidates[2])
	}

	// Winner suspended, verifier spawned, only created loser (pf-h2) deleted.
	if !slices.Equal(mock.suspended, []string{"pf-h3"}) {
		t.Errorf("suspended = %v, want [pf-h3]", mock.suspended)
	}
	if res.VerifierTask == nil || res.VerifierTask.GetMetadata().GetName() != "pf-verifier" {
		t.Errorf("expected verifier task pf-verifier, got %+v", res.VerifierTask)
	}
	if !slices.Equal(res.DeletedLosers, []string{"pf-h2"}) {
		t.Errorf("DeletedLosers = %v, want [pf-h2] (pf-h1 was never created)", res.DeletedLosers)
	}
}

func TestRun_AllHypothesesFailCleansUpCreatedTasks(t *testing.T) {
	mock := newMockAXClient()

	mock.onResume = func(_ context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error) {
		if req.GetName() == "fail-h1" {
			return nil, status.Error(codes.Unavailable, "runner did not accept task")
		}
		return &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: req.GetName()}}, nil
	}
	mock.onGet = func(_ context.Context, req *v1alpha1.GetTaskRequest, _ int) (*v1alpha1.Task, error) {
		return &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: req.GetName(), Atespace: req.GetAtespace()},
			Status: &v1alpha1.TaskStatus{
				State: v1alpha1.TaskState_TASK_STATE_RUNNING,
				Conditions: []*v1alpha1.Condition{
					{
						Type:    v1alpha1.ConditionWorkspaceReady,
						Status:  "False",
						Reason:  v1alpha1.WorkspaceReasonSetupFailed,
						Message: "git clone failed",
					},
				},
			},
		}, nil
	}

	orch := New(mock,
		WithLogger(discardLogger()),
		WithSleepFunc(func(_ context.Context, _ time.Duration) error { return nil }),
	)

	res, err := orch.Run(context.Background(), Config{
		RunID:     "fail",
		Workspace: "shared-ws",
	}, []Hypothesis{
		{ID: "h1", Goal: "resume fails"},
		{ID: "h2", Goal: "setup fails"},
	})
	if !errors.Is(err, ErrNoWinningCandidate) {
		t.Fatalf("expected ErrNoWinningCandidate, got %v", err)
	}
	if len(mock.suspended) != 0 {
		t.Errorf("expected no suspended tasks, got %v", mock.suspended)
	}
	if _, ok := mock.created["fail-verifier"]; ok {
		t.Errorf("verifier task must not be created when all hypotheses fail")
	}
	if !slices.Equal(res.DeletedLosers, []string{"fail-h1", "fail-h2"}) {
		t.Errorf("DeletedLosers = %v, want [fail-h1 fail-h2]", res.DeletedLosers)
	}
}

func TestPollTaskUntilReady_ExponentialBackoffAndTimeout(t *testing.T) {
	mock := newMockAXClient()
	mock.onGet = func(_ context.Context, req *v1alpha1.GetTaskRequest, attempt int) (*v1alpha1.Task, error) {
		if attempt == 2 {
			// Verify transient RPC errors are retried with backoff.
			return nil, status.Error(codes.Unavailable, "temporary control-plane blip")
		}
		if attempt == 5 {
			return readyTask(req.GetAtespace(), req.GetName(), "uid-5"), nil
		}
		return &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: req.GetName(), Atespace: req.GetAtespace()},
			Status:   &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_RESUMING},
		}, nil
	}

	var recorded []time.Duration
	orch := New(mock,
		WithLogger(discardLogger()),
		WithSleepFunc(func(_ context.Context, d time.Duration) error {
			recorded = append(recorded, d)
			return nil
		}),
	)

	task, err := orch.pollTaskUntilReady(
		context.Background(),
		"default",
		"backoff-task",
		5*time.Second,
		10*time.Millisecond,
		35*time.Millisecond,
		2.0,
	)
	if err != nil {
		t.Fatalf("pollTaskUntilReady unexpected error: %v", err)
	}
	if task.GetStatus().GetActorUid() != "uid-5" {
		t.Errorf("actor_uid = %q, want uid-5", task.GetStatus().GetActorUid())
	}

	wantSleeps := []time.Duration{
		10 * time.Millisecond,
		20 * time.Millisecond,
		35 * time.Millisecond, // capped at maxInterval
		35 * time.Millisecond,
	}
	if !slices.Equal(recorded, wantSleeps) {
		t.Errorf("backoff intervals = %v, want %v", recorded, wantSleeps)
	}

	// Verify context timeout terminates polling cleanly.
	mock.onGet = func(_ context.Context, req *v1alpha1.GetTaskRequest, _ int) (*v1alpha1.Task, error) {
		return &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: req.GetName(), Atespace: req.GetAtespace()},
			Status:   &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_RESUMING},
		}, nil
	}
	orchRealSleep := New(mock, WithLogger(discardLogger()))
	_, err = orchRealSleep.pollTaskUntilReady(
		context.Background(),
		"default",
		"timeout-task",
		25*time.Millisecond,
		5*time.Millisecond,
		10*time.Millisecond,
		2.0,
	)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("expected context.DeadlineExceeded, got %v", err)
	}
}

func TestRun_ValidationErrors(t *testing.T) {
	orch := New(newMockAXClient(), WithLogger(discardLogger()))

	if _, err := orch.Run(context.Background(), Config{Workspace: "ws"}, nil); !errors.Is(err, ErrNoHypotheses) {
		t.Errorf("expected ErrNoHypotheses, got %v", err)
	}
	if _, err := orch.Run(context.Background(), Config{}, []Hypothesis{{ID: "h1"}}); !errors.Is(err, ErrMissingWorkspace) {
		t.Errorf("expected ErrMissingWorkspace, got %v", err)
	}
}

func hasEnv(envs []*v1alpha1.EnvVar, name, value string) bool {
	for _, e := range envs {
		if e.GetName() == name && e.GetValue() == value {
			return true
		}
	}
	return false
}
