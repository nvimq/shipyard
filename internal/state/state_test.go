package state

import "testing"

func TestNext(t *testing.T) {
	events := []Event{EventClaim, EventApplied, EventVerified, EventFail, EventRolledBack, EventAbort, EventCancel}

	// want lists every allowed transition; every other (state, event) pair must be rejected.
	want := map[State]map[Event]State{
		Pending:     {EventClaim: Running, EventCancel: Cancelled},
		Running:     {EventApplied: Verifying, EventFail: RollingBack, EventAbort: Failed},
		Verifying:   {EventVerified: Succeeded, EventFail: RollingBack, EventAbort: Failed},
		RollingBack: {EventRolledBack: RolledBack, EventAbort: Failed},
		Succeeded:   {},
		Failed:      {},
		RolledBack:  {},
		Cancelled:   {},
	}

	for _, from := range All {
		for _, ev := range events {
			to, err := Next(from, ev)
			exp, allowed := want[from][ev]
			switch {
			case allowed && err != nil:
				t.Errorf("Next(%s, %s): unexpected error %v", from, ev, err)
			case allowed && to != exp:
				t.Errorf("Next(%s, %s) = %s, want %s", from, ev, to, exp)
			case !allowed && err == nil:
				t.Errorf("Next(%s, %s) = %s, want error", from, ev, to)
			}
		}
	}
}

func TestTerminalStatesHaveNoTransitions(t *testing.T) {
	for e := range transitions {
		if e.from.Terminal() {
			t.Errorf("terminal state %s has outgoing transition on %s", e.from, e.event)
		}
	}
}

func TestActiveAndTerminalPartitionStates(t *testing.T) {
	for _, s := range All {
		if s.IsActive() == s.Terminal() {
			t.Errorf("state %s: active=%v terminal=%v, want exactly one", s, s.IsActive(), s.Terminal())
		}
		if !s.Valid() {
			t.Errorf("state %s reported invalid", s)
		}
	}
	if State("bogus").Valid() {
		t.Error("unknown state reported valid")
	}
}

func TestHappyPath(t *testing.T) {
	s := Pending
	for _, ev := range []Event{EventClaim, EventApplied, EventVerified} {
		var err error
		if s, err = Next(s, ev); err != nil {
			t.Fatal(err)
		}
	}
	if s != Succeeded {
		t.Fatalf("got %s, want %s", s, Succeeded)
	}
}
