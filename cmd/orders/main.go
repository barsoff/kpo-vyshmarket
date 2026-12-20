package main

import (
	"context"

	"kpo-vyshmarket/internal/app"
	"kpo-vyshmarket/internal/broker"
	"kpo-vyshmarket/internal/orders"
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
	writer := broker.NewWriter(address, broker.Requested)
	defer writer.Close()
	service := orders.Service{DB: db}
	return app.Serve(ctx, service.Routes(),
		func(ctx context.Context) { broker.Publish(ctx, db, writer) },
		func(ctx context.Context) {
			broker.Consume(ctx, address, broker.Completed, "orders", service.ApplyResult)
		},
	)
}
