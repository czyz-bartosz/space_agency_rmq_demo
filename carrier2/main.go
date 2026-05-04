package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"

	rmqhelp "example.com/rabit/internal/rmq"
	rmq "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
)

const brokerURI = "amqp://guest:guest@localhost:5672/"

func main() {
	carrierName := getCarrierName(os.Args)
	ctx, cancel := context.WithCancel(context.Background())
	env := rmq.NewEnvironment(brokerURI, nil)
	conn, err := env.NewConnection(ctx)
	var wg sync.WaitGroup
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
	carrierQInfo, err := rmqhelp.DeclareCarrierQueue(ctx, conn, carrierName)
	if err != nil {
		panic(err)
	}
	consumer, err := conn.NewConsumer(ctx, carrierQInfo.QueueName, nil)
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
	cargoResponder, err := rmqhelp.CreateCargoResponder(ctx, conn, carrierName)
	defer func() { _ = cargoResponder.Close(context.Background()) }()
	satelliteResponder, err := rmqhelp.CreateSatelliteResponder(ctx, conn, carrierName)
	defer func() { _ = satelliteResponder.Close(context.Background()) }()
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("Type 'quit' to exit: ")
		text, _ := reader.ReadString('\n')
		if strings.TrimSpace(text) == "quit" {
			cancel()
			break
		}
	}
	wg.Wait()
}

func getCarrierName(args []string) string {
	if len(args) < 2 {
		slog.Error("Carrier name has not been provided.")
		panic("carrier name has not been provided")
	}
	return args[1]
}
