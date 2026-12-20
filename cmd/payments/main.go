package main

import (
	"context"

	"kpo-vyshmarket/internal/app"
	"kpo-vyshmarket/internal/broker"
	"kpo-vyshmarket/internal/payments"
)

func main() {
	app.Main(run)
}

func run(ctx context.Context) error {
	db, err := app.OpenDB(ctx)
	if err != nil {
		return err
	}
	defer db.Close()
	address := app.Env("KAFKA_ADDR", "kafka:9092")
	writer := broker.NewWriter(address, broker.Completed)
	defer writer.Close()
	service := payments.Service{DB: db}
	return app.Serve(ctx, service.Routes(), service.ProcessInbox,
		func(ctx context.Context) { broker.Publish(ctx, db, writer) },
		func(ctx context.Context) { broker.Consume(ctx, address, broker.Requested, "payments", service.Receive) },
	)
}
