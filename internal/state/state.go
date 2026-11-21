// Package state defines the deployment lifecycle as a pure state machine.
//
// The machine has no I/O: the store persists the result of Next and the
// worker decides which event to fire. Keeping it pure makes the lifecycle
// exhaustively table-testable and keeps every allowed transition in one place.
//
//	pending ──claim──▶ running ──applied──▶ verifying ──verified──▶ succeeded
//	   │                  │                     │
//	   │                  │ apply failed        │ gate failed
//	   │                  ▼                     ▼
//	   │               rolling_back ◀───────────┘
//	   │                  │        │
//	   │      rolled back ▼        ▼ rollback failed
//	   │             rolled_back  failed
//	   └──cancel──▶ cancelled
//
// "failed" is always terminal. A deployment that fails before anything can be
// rolled back (no previous release) goes straight from running/verifying to
// failed via EventAbort.
package state

import (
	"errors"
	"fmt"
)

// ErrInvalidTransition is returned by Next for transitions the machine does not allow.
var ErrInvalidTransition = errors.New("invalid transition")

// State is a deployment status as stored in the deployments.status column.
type State string

// Deployment states.
const (
	Pending     State = "pending"
	Running     State = "running"
	Verifying   State = "verifying"
	RollingBack State = "rolling_back"
	Succeeded   State = "succeeded"
	Failed      State = "failed"
	RolledBack  State = "rolled_back"
	Cancelled   State = "cancelled"
)

// All lists every state in lifecycle order.
var All = []State{Pending, Running, Verifying, RollingBack, Succeeded, Failed, RolledBack, Cancelled}

// Active states hold the per-(service, environment) lock. This list must match
// the predicate of the deployments_one_active partial unique index.
var Active = []State{Pending, Running, Verifying, RollingBack}

// Event is something that happened to a deployment.
type Event string

// Events that drive transitions.
const (
	EventClaim      Event = "claim"       // a worker picked up a pending deployment
	EventApplied    Event = "applied"     // the target applied the new version
	EventVerified   Event = "verified"    // target verification and health gates passed
	EventFail       Event = "fail"        // apply or verification failed; roll back
	EventRolledBack Event = "rolled_back" // rollback finished
	EventAbort      Event = "abort"       // unrecoverable error; give up without (further) rollback
	EventCancel     Event = "cancel"      // a user cancelled a pending deployment
)

type edge struct {
	from  State
	event Event
}

var transitions = map[edge]State{
	{Pending, EventClaim}:          Running,
	{Pending, EventCancel}:         Cancelled,
	{Running, EventApplied}:        Verifying,
	{Running, EventFail}:           RollingBack,
	{Running, EventAbort}:          Failed,
	{Verifying, EventVerified}:     Succeeded,
	{Verifying, EventFail}:         RollingBack,
	{Verifying, EventAbort}:        Failed,
	{RollingBack, EventRolledBack}: RolledBack,
	{RollingBack, EventAbort}:      Failed,
}

// Next returns the state reached by applying ev in from, or an error if the
// transition is not allowed.
func Next(from State, ev Event) (State, error) {
	to, ok := transitions[edge{from, ev}]
	if !ok {
		return "", fmt.Errorf("%w: %q on event %q", ErrInvalidTransition, from, ev)
	}
	return to, nil
}

// Terminal reports whether no further transitions are possible from s.
func (s State) Terminal() bool {
	switch s {
	case Succeeded, Failed, RolledBack, Cancelled:
		return true
	}
	return false
}

// IsActive reports whether s holds the per-(service, environment) lock.
func (s State) IsActive() bool {
	for _, a := range Active {
		if s == a {
			return true
		}
	}
	return false
}

// Valid reports whether s is a known state.
func (s State) Valid() bool {
	for _, a := range All {
		if s == a {
			return true
		}
	}
	return false
}
