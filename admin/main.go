package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	rmqhelp "example.com/rabit/internal/rmq"
	rmq "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
)

const brokerURI = "amqp://guest:guest@localhost:5672/"

func main() {
	slog.Info("Hello admin")
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var wg sync.WaitGroup
	env := rmq.NewEnvironment(brokerURI, nil)
	conn, err := env.NewConnection(ctx)
	if err != nil {
		slog.Error(
			"Failed to connect to RabbitMQ",
			slog.Any("error", err),
		)
		panic(err)
	}
	defer func() {
		_ = env.CloseConnections(context.Background())
	}()
	err = rmqhelp.DeclareNodesAndBindings(ctx, conn)
	if err != nil {
		panic(err)
	}
	exchangeBaseAddress := rmq.ExchangeAddress{
		Exchange: rmqhelp.SpaceExchangeName,
		Key:      "",
	}
	exchangeAddressWithAdminAgenciesKey := exchangeBaseAddress
	exchangeAddressWithAdminAgenciesKey.Key = rmqhelp.AdminAgenciesKey
	exchangeAddressWithAdminCarriersKey := exchangeBaseAddress
	exchangeAddressWithAdminCarriersKey.Key = rmqhelp.AdminCarriersKey
	exchangeAddressWithAdminAllKey := exchangeBaseAddress
	exchangeAddressWithAdminAllKey.Key = rmqhelp.AdminAllKey
	publisher, err := conn.NewPublisher(ctx, nil, nil)
	if err != nil {
		panic("failed to create publisher")
	}

	consumer, err := conn.NewConsumer(ctx, rmqhelp.AdminQName, nil)
	if err != nil {
		panic(err)
	}
	defer func() {
		_ = consumer.Close(context.Background())
	}()

	wg.Go(func() {
		for {
			delivery, err := consumer.Receive(ctx)
			if err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				slog.Error("Failed to receive a message", "error", err)
			}
			msg := delivery.Message()
			var body string
			if len(msg.Data) > 0 {
				body = string(msg.Data[0])
			}
			slog.Info("Received a message", "message", body)
			err = delivery.Accept(ctx)
			if err != nil {
				slog.Error("Failed to accept message", "error", err)
			}
		}
	})

	inputChan := make(chan string)

	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			inputChan <- scanner.Text()
		}
		if err := scanner.Err(); err != nil {
			slog.Error("Error occurred during reading input", slog.Any("error", err))
		}
		close(inputChan)
	}()

Loop:
	for {
		select {
		case <-ctx.Done():
			slog.Info("Interrupt received, beginning graceful shutdown...")
			break Loop

		case input, ok := <-inputChan:
			if !ok {
				break Loop
			}

			words := strings.Fields(input)
			if len(words) == 0 {
				continue
			}
			command := strings.ToLower(words[0])

			switch command {
			case "all":
				sendMessage(ctx, command, &exchangeAddressWithAdminAllKey, publisher)
			case "agencies":
				sendMessage(ctx, command, &exchangeAddressWithAdminAgenciesKey, publisher)
			case "carriers":
				sendMessage(ctx, command, &exchangeAddressWithAdminCarriersKey, publisher)
			case "exit", "quit":
				slog.Info("Exiting application...")
				cancel()
				break Loop
			}
		}
	}
	wg.Wait()
}

func sendMessage(ctx context.Context, target string, address rmq.ITargetAddress, publisher *rmq.Publisher) {
	message := rmq.NewMessage([]byte(fmt.Appendf(nil, "Hello %s from admin!", target)))
	err := rmq.MessagePropertyToAddress(message, address)
	if err != nil {
		slog.Error("failed to assign address to message")
	}
	res, err := publisher.Publish(ctx, message)
	if err != nil {
		slog.Error("Request error", slog.Any("error", err))
	}
	switch res.Outcome.(type) {
	case *rmq.StateAccepted:
		slog.Info("Sent")
	case *rmq.StateRejected:
		slog.Error("Message was rejected", slog.Any("error", res.Outcome))
	case *rmq.StateReleased:
		slog.Error("Message was released", slog.Any("error", res.Outcome))
	case *rmq.StateModified:
		slog.Error("Message was modified", slog.Any("error", res.Outcome))
	default:
		slog.Error("Unexpected publish outcome", slog.Any("error", res.Outcome))
	}
}
