// Package main demonstrates resumable jobs using a PostgreSQL lease per step.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

const schema = `CREATE TABLE IF NOT EXISTS workflow_jobs(
 id text PRIMARY KEY, payload text NOT NULL,
 step int NOT NULL DEFAULT 0 CHECK(step in(0,1)),
 state text NOT NULL DEFAULT 'ready' CHECK(state in ('ready','leased','done','dead')),
 attempts int NOT NULL DEFAULT 0, epoch bigint NOT NULL DEFAULT 0,
 due timestamptz NOT NULL DEFAULT clock_timestamp(), last_error text,
 result text
);
CREATE INDEX IF NOT EXISTS due_jobs ON workflow_jobs(due,id) WHERE state IN ('ready','leased');`

type Queue struct {
	DB    *pgxpool.Pool
	Lease time.Duration
}
type Job struct {
	ID, Payload    string
	Step, Attempts int
	Epoch          int64
}

var ErrConflict = errors.New("request ID reused with different input")
var ErrStale = errors.New("lease expired or superseded")

func (q Queue) Enqueue(ctx context.Context, id, body string) error {
	if id == "" || len(id) > 128 || len(body) > 65536 {
		return errors.New("invalid key or oversized payload")
	}
	// An identical retry is allowed even after the workflow finishes.
	tag, err := q.DB.Exec(ctx, `INSERT INTO workflow_jobs(id,payload) VALUES($1,$2)
 ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE workflow_jobs.payload=excluded.payload`, id, body)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return err
}

func (q Queue) Claim(ctx context.Context) (Job, error) {
	ctx, span := otel.Tracer("workflows").Start(ctx, "queue.claim")
	defer span.End()
	var j Job
	if q.Lease < time.Millisecond {
		return j, errors.New("lease too short")
	}
	// A worker that dies on its final attempt cannot acknowledge failure.
	_, err := q.DB.Exec(ctx, `WITH stale AS (
 SELECT id FROM workflow_jobs WHERE state='leased' AND attempts>=3 AND due<=now()
 ORDER BY due,id LIMIT 32 FOR UPDATE SKIP LOCKED)
 UPDATE workflow_jobs w SET state='dead',last_error='lease exhausted'
 FROM stale WHERE w.id=stale.id`)
	if err != nil {
		return j, err
	}
	err = q.DB.QueryRow(ctx, `WITH picked AS (
 SELECT id FROM workflow_jobs WHERE state IN ('ready','leased') AND attempts<3 AND due<=now()
 ORDER BY due,id LIMIT 1 FOR UPDATE SKIP LOCKED)
 UPDATE workflow_jobs w SET state='leased',attempts=w.attempts+1,epoch=w.epoch+1,
 due=clock_timestamp()+$1::bigint * interval '1 millisecond'
 FROM picked WHERE w.id=picked.id RETURNING w.id,payload,step,attempts,epoch`, q.Lease.Milliseconds()).
		Scan(&j.ID, &j.Payload, &j.Step, &j.Attempts, &j.Epoch)
	if err == nil {
		span.SetAttributes(attribute.Int("step", j.Step), attribute.Int("attempt", j.Attempts))
	}
	return j, err
}

// Finish advances validation to processing, records the final result, or schedules a retry.
// The lease epoch fences off a previous worker even when it knows the same job ID.
func (q Queue) Finish(ctx context.Context, j Job, result string, failed bool) error {
	ctx, span := otel.Tracer("workflows").Start(ctx, "queue.finish")
	defer span.End()
	span.SetAttributes(attribute.Bool("failed", failed))
	tag, err := q.DB.Exec(ctx, `UPDATE workflow_jobs SET
 state=CASE WHEN $3 THEN CASE WHEN attempts>=3 THEN 'dead' ELSE 'ready' END
            WHEN step=0 THEN 'ready' ELSE 'done' END,
 last_error=CASE WHEN $3 THEN 'step failed' ELSE NULL END,
 result=CASE WHEN NOT $3 AND step=1 THEN $4 ELSE NULL END,
 due=clock_timestamp()+CASE WHEN $3 THEN (1 << (attempts-1))*interval '1 second' ELSE interval '0' END,
 step=CASE WHEN $3 THEN step ELSE 1 END,
 attempts=CASE WHEN $3 THEN attempts ELSE 0 END
 WHERE id=$1 AND epoch=$2 AND state='leased' AND due>clock_timestamp()`, j.ID, j.Epoch, failed, result)
	if err == nil && tag.RowsAffected() != 1 {
		return ErrStale
	}
	return err
}

func (q Queue) Process(ctx context.Context, fn func(Job) (string, error)) (bool, error) {
	j, err := q.Claim(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim: %w", err)
	}
	value, failure := fn(j)
	return true, q.Finish(ctx, j, value, failure != nil)
}
