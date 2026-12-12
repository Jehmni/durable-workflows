package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"os"
	"sync"
	"testing"
	"time"
)

func fresh(t testing.TB) Queue {
	t.Helper()
	ctx := context.Background()
	dsn := os.Getenv("WORKFLOW_DB")
	if dsn == "" {
		t.Skip("requires disposable PostgreSQL via WORKFLOW_DB")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid DSN")
	}
	db, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("test_%d", time.Now().UnixNano())
	if _, err = db.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, e := db.Exec(ctx, "DROP SCHEMA "+name+" CASCADE")
		if e != nil {
			t.Error(e)
		}
		db.Close()
	})
	cfg.ConnConfig.RuntimeParams["search_path"] = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err = pool.Exec(ctx, schema); err != nil {
		t.Fatal(err)
	}
	return Queue{pool, time.Minute}
}
func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func forceDue(t testing.TB, q Queue) {
	_, err := q.DB.Exec(context.Background(), "UPDATE workflow_jobs SET due=now()-interval '1 second'")
	must(t, err)
}
func TestHandler(t *testing.T) {
	if _, e := handler(Job{}); e == nil {
		t.Fatal("empty input")
	}
	if v, e := handler(Job{Payload: "abc", Step: 1}); e != nil || len(v) != 64 {
		t.Fatal("missing digest")
	}
}
func TestRecovery(t *testing.T) {
	ctx := context.Background()
	q := fresh(t)
	must(t, q.Enqueue(ctx, "key", "data"))
	must(t, q.Enqueue(ctx, "key", "data"))
	if !errors.Is(q.Enqueue(ctx, "key", "other"), ErrConflict) {
		t.Fatal("payload conflict accepted")
	}
	old, e := q.Claim(ctx)
	must(t, e)
	forceDue(t, q)
	replacement, e := q.Claim(ctx)
	must(t, e)
	if !errors.Is(q.Finish(ctx, old, "", false), ErrStale) {
		t.Fatal("stale write")
	}
	must(t, q.Finish(ctx, replacement, "", false))
	last, e := q.Claim(ctx)
	must(t, e)
	if last.Step != 1 || last.Attempts != 1 {
		t.Fatal(last)
	}
	must(t, q.Finish(ctx, last, "ok", false))
	must(t, q.Enqueue(ctx, "key", "data"))
	if _, e = q.Claim(ctx); !errors.Is(e, pgx.ErrNoRows) {
		t.Fatal("completed job ran again")
	}
}
func TestDeadLetters(t *testing.T) {
	ctx := context.Background()
	for _, crash := range []bool{false, true} {
		q := fresh(t)
		must(t, q.Enqueue(ctx, "retry", "x"))
		for i := 1; i <= 3; i++ {
			j, e := q.Claim(ctx)
			must(t, e)
			if j.Attempts != i {
				t.Fatal(j)
			}
			if !crash {
				must(t, q.Finish(ctx, j, "", true))
			}
			if _, err := q.Claim(ctx); !errors.Is(err, pgx.ErrNoRows) {
				t.Fatal("immediate retry", err)
			}
			forceDue(t, q)
		}
		if _, e := q.Claim(ctx); !errors.Is(e, pgx.ErrNoRows) {
			t.Fatal(e)
		}
		var state string
		must(t, q.DB.QueryRow(ctx, "SELECT state FROM workflow_jobs").Scan(&state))
		if state != "dead" {
			t.Fatal(state)
		}
	}
}
func TestContention(t *testing.T) {
	q := fresh(t)
	ctx := context.Background()
	const n = 48
	for i := 0; i < n; i++ {
		must(t, q.Enqueue(ctx, fmt.Sprint(i), "payload"))
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				ok, e := q.Process(ctx, handler)
				if e != nil {
					t.Error(e)
					return
				}
				if !ok {
					return
				}
			}
		}()
	}
	wg.Wait()
	var count int
	must(t, q.DB.QueryRow(ctx, "SELECT count(*) FROM workflow_jobs WHERE state='done' AND epoch=2 AND length(result)=64").Scan(&count))
	if count != n {
		t.Fatal(count)
	}
}

func BenchmarkWorkflow(b *testing.B) {
	q := fresh(b)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		must(b, q.Enqueue(ctx, fmt.Sprint(i), "payload"))
		for step := 0; step < 2; step++ {
			ok, err := q.Process(ctx, handler)
			must(b, err)
			if !ok {
				b.Fatal("missing step")
			}
		}
	}
	b.StopTimer()
}
