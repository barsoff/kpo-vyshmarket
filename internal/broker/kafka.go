package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

var ErrInvalidEvent = errors.New("некорректное событие")

func NewWriter(address, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr: kafka.TCP(address), Topic: topic, Balancer: &kafka.Hash{},
		BatchSize: 1, MaxAttempts: 1, RequiredAcks: kafka.RequireAll,
		ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second,
	}
}

func Consume(ctx context.Context, address, topic, group string, handle func(context.Context, []byte) error) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{address}, Topic: topic, GroupID: group,
		StartOffset: kafka.FirstOffset, CommitInterval: 0,
		Dialer:   &kafka.Dialer{Timeout: 3 * time.Second},
		MinBytes: 1, MaxBytes: 64 << 10, MaxWait: time.Second,
		SessionTimeout: 12 * time.Second, RebalanceTimeout: 12 * time.Second,
		ErrorLogger: kafka.LoggerFunc(func(format string, args ...any) {
			slog.Warn("ошибка чтения Kafka", "topic", topic, "err", fmt.Sprintf(format, args...))
		}),
	})
	defer reader.Close()
	dlq := NewWriter(address, "payment.dlq")
	defer dlq.Close()
	for ctx.Err() == nil {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("не удалось получить событие", "err", err)
				Pause(ctx, time.Second)
			}
			continue
		}
		if !retryMessage(ctx, message, "обработка события", func(attempt context.Context) error {
			err := handle(attempt, message.Value)
			if errors.Is(err, ErrInvalidEvent) {
				return sendToDLQ(attempt, dlq, message, err)
			}
			return err
		}) {
			return
		}
		retryMessage(ctx, message, "подтверждение offset", func(attempt context.Context) error {
			return reader.CommitMessages(attempt, message)
		})
	}
}

func sendToDLQ(ctx context.Context, writer *kafka.Writer, message kafka.Message, cause error) error {
	rejected := kafka.Message{
		Key: message.Key, Value: message.Value,
		Headers: []kafka.Header{
			{Key: "topic", Value: []byte(message.Topic)},
			{Key: "partition", Value: []byte(strconv.Itoa(message.Partition))},
			{Key: "offset", Value: []byte(strconv.FormatInt(message.Offset, 10))},
			{Key: "error", Value: []byte(cause.Error())},
		},
	}
	if err := writer.WriteMessages(ctx, rejected); err != nil {
		return fmt.Errorf("записать в DLQ: %w", err)
	}
	slog.Warn("событие отправлено в DLQ", "topic", message.Topic, "partition", message.Partition,
		"offset", message.Offset, "err", cause)
	return nil
}

func retryMessage(ctx context.Context, message kafka.Message, operation string, run func(context.Context) error) bool {
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := run(attempt)
		cancel()
		if err == nil {
			return true
		}
		if ctx.Err() == nil {
			slog.Warn("операция Kafka будет повторена", "operation", operation, "topic", message.Topic,
				"partition", message.Partition, "offset", message.Offset, "order_id", string(message.Key), "err", err)
			Pause(ctx, time.Second)
		}
	}
	return false
}

func Pause(ctx context.Context, delay time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(delay):
	}
}
