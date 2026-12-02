package repository

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"monitor-remote/internal/models"
)

// RunningInstances lists the application instances that the SDK registered and
// that have not ended (ADR-0024), oldest first.
func (r *QueueRepository) RunningInstances(ctx context.Context) ([]models.AppInstance, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id,app_name,environment,pid,process_start_ticks,pid_namespace,
 lease_seconds,started_at,last_beat_at FROM app_instances WHERE state='running' ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("list running application instances: %w", err)
	}
	defer rows.Close()
	var instances []models.AppInstance
	for rows.Next() {
		instance, err := scanInstance(rows)
		if err != nil {
			return nil, err
		}
		instances = append(instances, instance)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list running application instances: %w", err)
	}
	return instances, nil
}

func scanInstance(rows *sql.Rows) (models.AppInstance, error) {
	var instance models.AppInstance
	var ticks sql.NullInt64
	var namespace sql.NullString
	var leaseSeconds int64
	var startedAt, lastBeatAt string
	if err := rows.Scan(&instance.ID, &instance.AppName, &instance.Environment, &instance.PID, &ticks, &namespace,
		&leaseSeconds, &startedAt, &lastBeatAt); err != nil {
		return instance, fmt.Errorf("read application instance: %w", err)
	}
	if ticks.Valid {
		instance.ProcessStartTicks = &ticks.Int64
	}
	if namespace.Valid {
		instance.PIDNamespace = &namespace.String
	}
	instance.Lease = time.Duration(leaseSeconds) * time.Second
	var err error
	if instance.StartedAt, err = parseSQLiteTime(startedAt); err != nil {
		return instance, fmt.Errorf("application instance %d start time: %w", instance.ID, err)
	}
	if instance.LastBeatAt, err = parseSQLiteTime(lastBeatAt); err != nil {
		return instance, fmt.Errorf("application instance %d lease: %w", instance.ID, err)
	}
	return instance, nil
}

// EndInstance ends a running instance and queues the log that reports it, in
// one transaction. It returns false, and writes nothing, if the instance was
// meanwhile closed or renewed its lease: the application is not dead.
func (r *QueueRepository) EndInstance(ctx context.Context, end models.InstanceEnd) (bool, error) {
	if end.State != models.InstanceCrashed && end.State != models.InstanceLost {
		return false, fmt.Errorf("invalid end state %q", end.State)
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin instance end transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	result, err := tx.ExecContext(ctx, `UPDATE app_instances SET state=?, ended_at=?
 WHERE id=? AND state='running' AND last_beat_at=?`, end.State, end.EndedAt.UTC().Format(time.RFC3339Nano),
		end.Instance.ID, end.Instance.LastBeatAt.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return false, fmt.Errorf("end application instance %d: %w", end.Instance.ID, err)
	}
	if changed, err := result.RowsAffected(); err != nil || changed == 0 {
		return false, err
	}
	event := end.Event
	if err := insertErrorLog(ctx, tx, &event); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit instance end: %w", err)
	}
	return true, nil
}

// CleanupEndedInstances removes at most limit instances that ended more than
// days ago, with the same retention as delivered records. Running instances
// are never removed.
func (r *QueueRepository) CleanupEndedInstances(ctx context.Context, days, limit int, now time.Time) (int, error) {
	if days < 0 || days > 36500 || limit < 1 || limit > 10000 {
		return 0, fmt.Errorf("invalid application instance retention policy")
	}
	if days == 0 {
		return 0, nil
	}
	result, err := r.db.ExecContext(ctx, `DELETE FROM app_instances WHERE id IN (
 SELECT id FROM app_instances WHERE state<>'running' AND julianday(ended_at)<julianday(?) ORDER BY id LIMIT ?)`,
		now.UTC().AddDate(0, 0, -days).Format(time.RFC3339Nano), limit)
	if err != nil {
		return 0, fmt.Errorf("clean up ended application instances: %w", err)
	}
	removed, err := result.RowsAffected()
	return int(removed), err
}
