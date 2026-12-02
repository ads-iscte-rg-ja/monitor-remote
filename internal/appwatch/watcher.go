// Package appwatch detects application instances that died without reporting
// it (ADR-0024). The SDK registers each instance in the buffer and renews its
// lease; the watcher ends a running instance as crashed, when the runtime left
// its crash output, or as lost, when the process is gone or the lease expired,
// and queues a log that reports it. It is a producer of the remote's pipeline
// (ADR-0019): it writes to the buffer and never talks to central.
package appwatch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"monitor-remote/internal/models"
	"monitor-remote/internal/validation"
)

const (
	// leaseMisses is how many lease periods without a renewal mean lost: one
	// late renewal (a GC pause, a slow disk) is not a death.
	leaseMisses = 3
	// crashSettle is how long an unchanged crash output must wait when the
	// process is not visible, so that a crash still being written is not cut.
	crashSettle  = time.Second
	checkTimeout = 30 * time.Second
)

// Store is the buffer as the watcher needs it.
type Store interface {
	RunningInstances(ctx context.Context) ([]models.AppInstance, error)
	EndInstance(ctx context.Context, end models.InstanceEnd) (bool, error)
}

// Watcher checks the running instances of one buffer.
type Watcher struct {
	store     Store
	crashDir  string
	processes Processes
	now       func() time.Time
	logf      func(string, ...any)
	// started is when this agent started: while it was stopped nobody could
	// renew a lease, so a lease is never older than the agent.
	started time.Time
}

// New watches the instances in the buffer at bufferPath (an absolute path, as
// the SDK sees it), with processes as the view of this host.
func New(store Store, bufferPath string, processes Processes, logf func(string, ...any)) *Watcher {
	return &Watcher{store: store, crashDir: CrashDir(bufferPath), processes: processes, now: time.Now, logf: logf,
		started: time.Now().UTC()}
}

// Run checks at start, which finds the instances that died while the agent was
// stopped, and then after each interval, until ctx ends.
func Run(ctx context.Context, w *Watcher, interval time.Duration) {
	for ctx.Err() == nil {
		checkCtx, cancel := context.WithTimeout(ctx, checkTimeout)
		err := w.Check(checkCtx)
		cancel()
		if err != nil && ctx.Err() == nil {
			w.logf("application watch: %v", err)
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// Check ends every running instance that is dead. One instance's failure does
// not stop the others from being checked.
func (w *Watcher) Check(ctx context.Context) error {
	instances, err := w.store.RunningInstances(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, instance := range instances {
		if err := w.check(ctx, instance, w.now().UTC()); err != nil {
			errs = append(errs, fmt.Errorf("instance %d (%s): %w", instance.ID, instance.AppName, err))
		}
	}
	return errors.Join(errs...)
}

func (w *Watcher) check(ctx context.Context, instance models.AppInstance, now time.Time) error {
	path := crashFile(w.crashDir, instance.ID)
	crashed, readErr := readCrash(path)
	liveness := w.processes.Liveness(instance)
	// Measured from the later of the last renewal and this agent's start: after
	// a restart of the agent, every instance gets three leases to renew before
	// it counts as lost. A gone process is still detected at once.
	leaseFrom := instance.LastBeatAt
	if w.started.After(leaseFrom) {
		leaseFrom = w.started
	}
	leaseExpired := now.Sub(leaseFrom) > leaseMisses*instance.Lease
	if crashed.output != "" && crashComplete(crashed, liveness, leaseExpired, now) {
		return w.end(ctx, path, models.InstanceEnd{
			Instance: instance, State: models.InstanceCrashed, EndedAt: now, Event: crashEvent(instance, crashed, now),
		})
	}
	var reason string
	switch {
	case liveness == Gone:
		reason = "process_gone"
	case leaseExpired:
		reason = "lease_expired"
	default:
		return readErr
	}
	err := w.end(ctx, path, models.InstanceEnd{
		Instance: instance, State: models.InstanceLost, EndedAt: now, Event: lostEvent(instance, reason, now),
	})
	return errors.Join(readErr, err)
}

// crashComplete: the runtime writes the crash output while the process dies,
// so it is complete once the process is gone. Without a view of the process,
// it is complete when it stopped changing or when the lease expired.
func crashComplete(c crash, liveness Liveness, leaseExpired bool, now time.Time) bool {
	switch liveness {
	case Gone:
		return true
	case Alive:
		return leaseExpired
	default:
		return leaseExpired || now.Sub(c.writtenAt) >= crashSettle
	}
}

func (w *Watcher) end(ctx context.Context, path string, end models.InstanceEnd) error {
	ended, err := w.store.EndInstance(ctx, end)
	if err != nil || !ended {
		return err // not ended: closed or renewed meanwhile, so not dead
	}
	w.logf("application watch: %s instance %d of %s/%s (pid %d) is %s: %s", end.Event.Level, end.Instance.ID,
		end.Instance.AppName, end.Instance.Environment, end.Instance.PID, end.State, end.Event.Message)
	// The event is committed; the crash output, if any, has been reported.
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove reported crash output: %w", err)
	}
	return nil
}

type eventMetadata struct {
	Kind       string `json:"kind"`
	Reason     string `json:"reason,omitempty"`
	InstanceID int64  `json:"instance_id"`
	PID        int    `json:"pid"`
	StartedAt  string `json:"started_at"`
	LastBeatAt string `json:"last_beat_at"`
	Truncated  bool   `json:"stack_trace_truncated,omitempty"`
}

func metadata(instance models.AppInstance, kind, reason string, truncated bool) json.RawMessage {
	encoded, err := json.Marshal(eventMetadata{
		Kind: kind, Reason: reason, InstanceID: instance.ID, PID: instance.PID, Truncated: truncated,
		StartedAt: instance.StartedAt.UTC().Format(time.RFC3339Nano), LastBeatAt: instance.LastBeatAt.UTC().Format(time.RFC3339Nano),
	})
	if err != nil { // a struct of strings and numbers always encodes
		return json.RawMessage(`{"kind":"` + kind + `"}`)
	}
	return encoded
}

// crashEvent reports a crash at the time the runtime wrote it, with the crash
// output as the stack trace.
func crashEvent(instance models.AppInstance, c crash, now time.Time) models.ErrorLog {
	at := c.writtenAt.UTC()
	if at.IsZero() || at.After(now) || at.Before(instance.StartedAt) {
		at = now
	}
	stack := c.output
	return models.ErrorLog{
		AppName: instance.AppName, Environment: instance.Environment, Level: validation.LevelPanic,
		Message: "application crashed: " + c.headline(), StackTrace: &stack, CreatedAt: at,
		Metadata: metadata(instance, models.EventAppCrash, "", c.incomplete),
	}
}

// lostEvent reports a death without a cause, at the time it was detected; the
// metadata keeps the last sign of life.
func lostEvent(instance models.AppInstance, reason string, now time.Time) models.ErrorLog {
	message := "application instance lost: the process is gone without closing"
	if reason == "lease_expired" {
		message = fmt.Sprintf("application instance lost: no lease renewal for %s", now.Sub(instance.LastBeatAt).Truncate(time.Second))
	}
	return models.ErrorLog{
		AppName: instance.AppName, Environment: instance.Environment, Level: validation.LevelCritical,
		Message: message, CreatedAt: now, Metadata: metadata(instance, models.EventAppLost, reason, false),
	}
}
