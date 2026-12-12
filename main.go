package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/trace"
)

func handler(j Job) (string, error) {
	if j.Step == 0 {
		if strings.TrimSpace(j.Payload) == "" {
			return "", errors.New("no input")
		}
		return "", nil
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(j.Payload))), nil
}

func execute(ctx context.Context, args []string) error {
	dsn := os.Getenv("WORKFLOW_DB")
	if dsn == "" || len(args) == 0 {
		return errors.New("set WORKFLOW_DB and choose init, enqueue ID TEXT, worker, or status ID")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return errors.New("invalid database configuration")
	}
	defer pool.Close()
	q := Queue{pool, 30 * time.Second}
	switch args[0] {
	case "init":
		_, err = pool.Exec(ctx, schema)
		return err
	case "enqueue":
		if len(args) != 3 {
			return errors.New("enqueue ID TEXT")
		}
		return q.Enqueue(ctx, args[1], args[2])
	case "status":
		if len(args) != 2 {
			return errors.New("status ID")
		}
		var line string
		err = pool.QueryRow(ctx, "SELECT json_build_object('state',state,'step',step,'attempts',attempts,'result',result)::text FROM workflow_jobs WHERE id=$1", args[1]).Scan(&line)
		if err == nil {
			fmt.Println(line)
		}
		return err
	case "worker":
		for ctx.Err() == nil {
			busy, err := q.Process(ctx, handler)
			if err != nil && !errors.Is(err, ErrStale) {
				return err
			}
			if !busy {
				time.Sleep(150 * time.Millisecond)
			}
		}
		return nil
	default:
		return errors.New("unknown command")
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if os.Getenv("WORKFLOW_TRACE") == "1" {
		exp, err := stdouttrace.New()
		if err != nil {
			log.Fatal(err)
		}
		tp := trace.NewTracerProvider(trace.WithSyncer(exp))
		otel.SetTracerProvider(tp)
		defer tp.Shutdown(context.Background())
	}
	if err := execute(ctx, os.Args[1:]); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
