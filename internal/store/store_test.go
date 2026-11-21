package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/nvimq/shipyard/internal/state"
	"github.com/nvimq/shipyard/internal/store"
	"github.com/nvimq/shipyard/internal/testutil"
)

func newStore(t *testing.T) *store.Store {
	t.Helper()
	pool, _ := testutil.NewDB(t)
	s := store.New(pool)
	if err := s.SyncCatalog(context.Background(), []string{"api", "web"}, map[string]bool{"stage": false, "prod": true}); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestMigrateIsIdempotent(t *testing.T) {
	pool, _ := testutil.NewDB(t)
	applied, err := store.Migrate(context.Background(), pool, testutil.Discard())
	if err != nil {
		t.Fatal(err)
	}
	if len(applied) != 0 {
		t.Fatalf("second migrate applied %v", applied)
	}
	if err := store.CheckMigrated(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
}

func TestCreateIdempotencyAndConflict(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)

	nd := store.NewDeployment{Service: "api", Environment: "stage", Version: "1.0.0", IdempotencyKey: "job-1", RequestedBy: "ci"}
	d1, created, err := s.CreateDeployment(ctx, nd)
	if err != nil || !created {
		t.Fatalf("create: created=%v err=%v", created, err)
	}
	if d1.Status != state.Pending || d1.Kind != store.KindDeploy {
		t.Fatalf("unexpected deployment %+v", d1)
	}

	// Same key, same parameters: same deployment, not created.
	d2, created, err := s.CreateDeployment(ctx, nd)
	if err != nil || created || d2.ID != d1.ID {
		t.Fatalf("replay: id=%s created=%v err=%v", d2.ID, created, err)
	}

	// Same key, different version: rejected.
	bad := nd
	bad.Version = "2.0.0"
	if _, _, err := s.CreateDeployment(ctx, bad); !errors.Is(err, store.ErrIdempotencyMismatch) {
		t.Fatalf("mismatch: err=%v", err)
	}

	// New key while d1 is active: lock conflict naming d1.
	other := nd
	other.IdempotencyKey = "job-2"
	_, _, err = s.CreateDeployment(ctx, other)
	var conflict *store.ActiveConflictError
	if !errors.As(err, &conflict) || conflict.ActiveID != d1.ID {
		t.Fatalf("conflict: err=%v", err)
	}

	// Another environment is independent.
	other.Environment = "prod"
	if _, created, err := s.CreateDeployment(ctx, other); err != nil || !created {
		t.Fatalf("prod: created=%v err=%v", created, err)
	}

	// Once d1 is finished the lock is free again.
	if _, err := s.Transition(ctx, d1.ID, store.Change{Event: state.EventCancel, Actor: "ci"}); err != nil {
		t.Fatal(err)
	}
	other.Environment = "stage"
	other.IdempotencyKey = "job-3"
	if _, created, err := s.CreateDeployment(ctx, other); err != nil || !created {
		t.Fatalf("after cancel: created=%v err=%v", created, err)
	}
}

func TestConcurrentCreateOnlyOneWins(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	const n = 10
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		created   int
		conflicts int
	)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ok, err := s.CreateDeployment(ctx, store.NewDeployment{Service: "web", Environment: "stage", Version: "v" + string(rune('a'+i)), RequestedBy: "ci"})
			mu.Lock()
			defer mu.Unlock()
			var c *store.ActiveConflictError
			switch {
			case err == nil && ok:
				created++
			case errors.As(err, &c):
				conflicts++
			default:
				t.Errorf("unexpected: ok=%v err=%v", ok, err)
			}
		}()
	}
	wg.Wait()
	if created != 1 || conflicts != n-1 {
		t.Fatalf("created=%d conflicts=%d", created, conflicts)
	}
}

func TestClaimSkipLockedNoDoubleClaim(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	for _, svc := range []string{"api", "web"} {
		for _, env := range []string{"stage"} {
			if _, _, err := s.CreateDeployment(ctx, store.NewDeployment{Service: svc, Environment: env, Version: "1", RequestedBy: "ci"}); err != nil {
				t.Fatal(err)
			}
		}
	}

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		claims = map[string]string{}
	)
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			owner := "worker-" + string(rune('0'+i))
			d, err := s.Claim(ctx, owner, time.Minute)
			if err != nil {
				t.Error(err)
				return
			}
			if d == nil {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if prev, dup := claims[d.ID]; dup {
				t.Errorf("deployment %s claimed by %s and %s", d.ID, prev, owner)
			}
			claims[d.ID] = owner
		}()
	}
	wg.Wait()
	if len(claims) != 2 {
		t.Fatalf("claimed %d deployments, want 2", len(claims))
	}
}

func TestApprovalGatesClaim(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	d, _, err := s.CreateDeployment(ctx, store.NewDeployment{Service: "api", Environment: "prod", Version: "1", RequestedBy: "alice", ApprovalRequired: true})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.Claim(ctx, "w1", time.Minute); err != nil || got != nil {
		t.Fatalf("claimed unapproved deployment: %v %v", got, err)
	}
	if _, err := s.Approve(ctx, d.ID, "alice"); !errors.Is(err, store.ErrApproval) {
		t.Fatalf("self-approval: err=%v", err)
	}
	if _, err := s.Approve(ctx, d.ID, "bob"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Approve(ctx, d.ID, "carol"); !errors.Is(err, store.ErrApproval) {
		t.Fatalf("double approval: err=%v", err)
	}
	got, err := s.Claim(ctx, "w1", time.Minute)
	if err != nil || got == nil || got.ID != d.ID || got.Status != state.Running {
		t.Fatalf("claim after approval: %+v %v", got, err)
	}
}

func TestLeaseExpiryAndFencing(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	d, _, err := s.CreateDeployment(ctx, store.NewDeployment{Service: "api", Environment: "stage", Version: "1", RequestedBy: "ci"})
	if err != nil {
		t.Fatal(err)
	}

	// w1 claims with a tiny lease and "crashes".
	c1, err := s.Claim(ctx, "w1", 200*time.Millisecond)
	if err != nil || c1 == nil {
		t.Fatalf("claim w1: %v %v", c1, err)
	}
	if err := s.SaveTargetState(ctx, d.ID, "w1", json.RawMessage(`{"revision":3}`), "0.9"); err != nil {
		t.Fatal(err)
	}
	if again, _ := s.Claim(ctx, "w2", time.Minute); again != nil {
		t.Fatal("claimed a deployment with a live lease")
	}
	time.Sleep(300 * time.Millisecond)

	// w2 takes over; the status is preserved so it resumes.
	c2, err := s.Claim(ctx, "w2", time.Minute)
	if err != nil || c2 == nil || c2.ID != d.ID {
		t.Fatalf("reclaim: %+v %v", c2, err)
	}
	if c2.Status != state.Running || c2.Attempts != 2 || c2.LeaseOwner != "w2" {
		t.Fatalf("reclaimed row: status=%s attempts=%d owner=%s", c2.Status, c2.Attempts, c2.LeaseOwner)
	}
	// Target state from the first attempt survives and is not overwritten.
	if err := s.SaveTargetState(ctx, d.ID, "w2", json.RawMessage(`{"revision":4}`), "1"); err != nil {
		t.Fatal(err)
	}
	got, _ := s.GetDeployment(ctx, d.ID)
	if string(got.TargetState) != `{"revision": 3}` || got.PreviousVersion != "0.9" {
		t.Fatalf("target state overwritten: %s prev=%s", got.TargetState, got.PreviousVersion)
	}

	// The zombie w1 is fenced off.
	if err := s.ExtendLease(ctx, d.ID, "w1", time.Minute); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("zombie heartbeat: %v", err)
	}
	if _, err := s.Transition(ctx, d.ID, store.Change{Event: state.EventApplied, Owner: "w1"}); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("zombie transition: %v", err)
	}
	if err := s.SaveTargetState(ctx, d.ID, "w1", json.RawMessage(`{}`), ""); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("zombie save: %v", err)
	}

	// w2 finishes; terminal state releases the lease.
	if err := s.ExtendLease(ctx, d.ID, "w2", time.Minute); err != nil {
		t.Fatal(err)
	}
	for _, ev := range []state.Event{state.EventApplied, state.EventVerified} {
		if _, err := s.Transition(ctx, d.ID, store.Change{Event: ev, Owner: "w2"}); err != nil {
			t.Fatal(err)
		}
	}
	got, _ = s.GetDeployment(ctx, d.ID)
	if got.Status != state.Succeeded || got.LeaseOwner != "" || got.FinishedAt == nil {
		t.Fatalf("final row: %+v", got)
	}
	if err := s.ExtendLease(ctx, d.ID, "w2", time.Minute); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("heartbeat after finish: %v", err)
	}

	evs, err := s.Events(ctx, d.ID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var types []string
	for _, e := range evs {
		types = append(types, e.Type)
	}
	want := []string{"created", "claimed", "claimed", "state", "state"}
	if len(types) != len(want) {
		t.Fatalf("events %v, want %v", types, want)
	}
}

func TestInvalidTransitionRejected(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	d, _, _ := s.CreateDeployment(ctx, store.NewDeployment{Service: "api", Environment: "stage", Version: "1", RequestedBy: "ci"})
	if _, err := s.Transition(ctx, d.ID, store.Change{Event: state.EventVerified}); err == nil {
		t.Fatal("pending → verified accepted")
	}
}

func TestVersionsAndQueueDepth(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	deploy := func(version string, ok bool) {
		t.Helper()
		d, _, err := s.CreateDeployment(ctx, store.NewDeployment{Service: "api", Environment: "stage", Version: version, RequestedBy: "ci"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Claim(ctx, "w", time.Minute); err != nil {
			t.Fatal(err)
		}
		evs := []state.Event{state.EventApplied, state.EventVerified}
		if !ok {
			evs = []state.Event{state.EventFail, state.EventRolledBack}
		}
		for _, ev := range evs {
			if _, err := s.Transition(ctx, d.ID, store.Change{Event: ev, Owner: "w"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	deploy("1.0", true)
	deploy("1.1", true)
	deploy("1.2", false)

	if v, _ := s.CurrentVersion(ctx, "api", "stage"); v != "1.1" {
		t.Errorf("current = %s", v)
	}
	if v, _ := s.RollbackVersion(ctx, "api", "stage"); v != "1.0" {
		t.Errorf("rollback = %s", v)
	}

	if _, _, err := s.CreateDeployment(ctx, store.NewDeployment{Service: "api", Environment: "prod", Version: "1", RequestedBy: "ci", ApprovalRequired: true}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CreateDeployment(ctx, store.NewDeployment{Service: "web", Environment: "stage", Version: "1", RequestedBy: "ci"}); err != nil {
		t.Fatal(err)
	}
	depth, err := s.QueueDepth(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if depth["awaiting_approval"] != 1 || depth["pending"] != 1 {
		t.Fatalf("depth = %v", depth)
	}
}
