package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func Env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func Main(run func(context.Context) error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("сервис завершился с ошибкой", "err", err)
		os.Exit(1)
	}
}

func OpenDB(ctx context.Context) (*pgxpool.Pool, error) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return nil, errors.New("не задан DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("настроить БД: %w", err)
	}
	if err := db.Ping(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("подключиться к БД: %w", err)
	}
	return db, nil
}

func Serve(ctx context.Context, handler http.Handler, workers ...func(context.Context)) error {
	server := &http.Server{
		Addr: Env("LISTEN_ADDR", ":8080"), Handler: handler,
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 20 * time.Second, IdleTimeout: 60 * time.Second,
	}
	workerCtx, stopWorkers := context.WithCancel(ctx)
	var done sync.WaitGroup
	for _, worker := range workers {
		done.Add(1)
		go func() {
			defer done.Done()
			worker(workerCtx)
		}()
	}
	failed := make(chan error, 1)
	go func() {
		slog.Info("HTTP-сервер запущен", "addr", server.Addr)
		failed <- server.ListenAndServe()
	}()
	var err error
	select {
	case <-ctx.Done():
	case err = <-failed:
	}
	stopWorkers()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		_ = server.Close()
	}
	done.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return errors.Join(err, shutdownErr)
}
