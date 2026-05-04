package main

import (
	"bufio"
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"example.com/rabit/internal/agency"
	rmqhelp "example.com/rabit/internal/rmq"
	rmq "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
)

const brokerURI = "amqp://guest:guest@localhost:5672/"

func main() {
	agencyName := getAgencyName(os.Args)
	slog.Info("Hello", slog.String("agencyName", agencyName))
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
	agencyReplyQueue, err := rmqhelp.DeclareAgencyQueue(ctx, conn, agencyName)
	if err != nil {
		panic(err)
	}
	requester, err := agency.NewRequester(
		ctx,
		conn,
		*agencyReplyQueue,
	)
	if err != nil {
		panic(err)
	}
	defer func() {
		_ = requester.Close(context.Background())
	}()

	consumer, err := conn.NewConsumer(ctx, agencyReplyQueue.QueueName, nil)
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
			args := words[1:]

			switch command {
			case "request":
				if len(args) < 1 {
					slog.Error("Please provide request")
					continue
				}
				requestType := args[0]
				var res *rmq.PublishResult
				var err error

				switch requestType {
				case "p":
					res, err = requester.RequestPeople(ctx)
				case "c":
					res, err = requester.RequestCargo(ctx)
				case "s":
					res, err = requester.RequestSatellite(ctx)
				default:
					slog.Error("Please provide request type. One of [p, c, s]")
					continue
				}

				if err != nil {
					slog.Error("Request error", slog.Any("error", err))
					continue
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

			case "exit", "quit":
				slog.Info("Exiting application...")
				cancel()
				break Loop
			}
		}
	}
	wg.Wait()
}

func getAgencyName(args []string) string {
	if len(args) < 2 {
		slog.Error("Agency name has not been provided.")
		panic("agency name has not been provided")
	}
	return args[1]
}
