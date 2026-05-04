package rmq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Azure/go-amqp"
	rmq "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
)

const SpaceExchangeName = "space_topic"

const requestKeyPrefix = "request."

const AdminAllKey = "admin.all"
const AdminAgenciesKey = "admin.agencies"
const AdminCarriersKey = "admin.carriers"

const (
	requestPeopleKey    = requestKeyPrefix + "people"
	requestCargoKey     = requestKeyPrefix + "cargo"
	requestSatelliteKey = requestKeyPrefix + "satellite"
)

const AdminQName = "queue.admin.monitor"

const (
	peopleQName    = "queue.service.people"
	cargoQName     = "queue.service.cargo"
	satelliteQName = "queue.service.sattelite"
)

type NodeType string

const (
	ExchangeNode NodeType = "exchange"
	QueueNode    NodeType = "queue"
)

type DeclarationError struct {
	NodeType NodeType
	NodeName string
}

func (err DeclarationError) Error() string {
	return fmt.Sprintf("failed to declare %s %s", err.NodeType, err.NodeName)
}

type BindingError struct {
	NodeType NodeType
	NodeName string
}

func (err BindingError) Error() string {
	return fmt.Sprintf("failed to bind %s %s", err.NodeType, err.NodeName)
}

func CreatePeopleResponder(ctx context.Context, conn *rmq.AmqpConnection, carrierName string) (rmq.Responder, error) {
	return createResponder(ctx, conn, carrierName, peopleQName)
}

func CreateCargoResponder(ctx context.Context, conn *rmq.AmqpConnection, carrierName string) (rmq.Responder, error) {
	return createResponder(ctx, conn, carrierName, cargoQName)
}

func CreateSatelliteResponder(ctx context.Context, conn *rmq.AmqpConnection, carrierName string) (rmq.Responder, error) {
	return createResponder(ctx, conn, carrierName, satelliteQName)
}

func createResponder(ctx context.Context, conn *rmq.AmqpConnection, carrierName string, qName string) (rmq.Responder, error) {
	return conn.NewResponder(ctx, rmq.ResponderOptions{
		RequestQueue: qName,
		Handler: func(ctx context.Context, request *amqp.Message) (*amqp.Message, error) {
			slog.Info("Request received", slog.String("queue", qName), slog.Any("request", request))
			if len(request.Data) < 1 {
				slog.Error("failed to process request")
				return nil, errors.New("missing or empty payload")
			}
			return rmq.NewMessage(fmt.Appendf(nil, "Hi! Carrier: %s", carrierName)), nil
		},
	})
}

func DeclareNodesAndBindings(ctx context.Context, conn *rmq.AmqpConnection) error {
	_, err := conn.Management().DeclareExchange(ctx, &rmq.TopicExchangeSpecification{Name: SpaceExchangeName})
	if err != nil {
		return DeclarationError{NodeType: ExchangeNode, NodeName: SpaceExchangeName}
	}
	peopleQInfo, err := conn.Management().DeclareQueue(ctx, &rmq.ClassicQueueSpecification{
		Name: peopleQName,
	})
	if err != nil {
		return DeclarationError{NodeType: QueueNode, NodeName: peopleQName}
	}
	cargoQInfo, err := conn.Management().DeclareQueue(ctx, &rmq.ClassicQueueSpecification{
		Name: cargoQName,
	})
	if err != nil {
		return DeclarationError{NodeType: QueueNode, NodeName: cargoQName}
	}
	satelliteQInfo, err := conn.Management().DeclareQueue(ctx, &rmq.ClassicQueueSpecification{
		Name: satelliteQName,
	})
	if err != nil {
		return DeclarationError{NodeType: QueueNode, NodeName: satelliteQName}
	}
	_, err = conn.Management().DeclareQueue(ctx, &rmq.ClassicQueueSpecification{
		Name: AdminQName,
	})
	if err != nil {
		return DeclarationError{NodeType: QueueNode, NodeName: AdminQName}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: AdminQName,
		BindingKey:       "#",
	})
	if err != nil {
		return BindingError{NodeType: QueueNode, NodeName: AdminQName}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: peopleQInfo.Name(),
		BindingKey:       requestPeopleKey,
	})
	if err != nil {
		return BindingError{NodeType: QueueNode, NodeName: peopleQInfo.Name()}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: cargoQInfo.Name(),
		BindingKey:       requestCargoKey,
	})
	if err != nil {
		return BindingError{NodeType: QueueNode, NodeName: cargoQInfo.Name()}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: satelliteQInfo.Name(),
		BindingKey:       requestSatelliteKey,
	})
	if err != nil {
		return BindingError{NodeType: QueueNode, NodeName: satelliteQInfo.Name()}
	}
	return nil
}

type QueueInfo struct {
	QueueName    string
	ExchangeName string
	RoutingKey   string
}

func DeclareCarrierQueue(ctx context.Context, conn *rmq.AmqpConnection, carrierName string) (*QueueInfo, error) {
	queueName := "queue.carrier." + carrierName
	replyQueue, err := conn.Management().DeclareQueue(ctx, &rmq.ClassicQueueSpecification{
		Name:       queueName,
		MessageTTL: int64(time.Hour / time.Millisecond),
	})
	if err != nil {
		return nil, DeclarationError{NodeType: QueueNode, NodeName: queueName}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: replyQueue.Name(),
		BindingKey:       AdminAllKey,
	})
	if err != nil {
		return nil, BindingError{NodeType: QueueNode, NodeName: queueName}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: replyQueue.Name(),
		BindingKey:       AdminCarriersKey,
	})
	if err != nil {
		return nil, BindingError{NodeType: QueueNode, NodeName: queueName}
	}
	return &QueueInfo{QueueName: queueName, ExchangeName: SpaceExchangeName}, nil
}

func DeclareAgencyQueue(ctx context.Context, conn *rmq.AmqpConnection, agencyName string) (*QueueInfo, error) {
	replyAgencyKey := "request.reply." + agencyName
	queueName := "queue.agency." + agencyName
	replyQueue, err := conn.Management().DeclareQueue(ctx, &rmq.ClassicQueueSpecification{
		Name:       queueName,
		MessageTTL: int64(time.Hour / time.Millisecond),
	})
	if err != nil {
		return nil, DeclarationError{NodeType: QueueNode, NodeName: queueName}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: replyQueue.Name(),
		BindingKey:       replyAgencyKey,
	})
	if err != nil {
		return nil, BindingError{NodeType: QueueNode, NodeName: queueName}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: replyQueue.Name(),
		BindingKey:       AdminAllKey,
	})
	if err != nil {
		return nil, BindingError{NodeType: QueueNode, NodeName: queueName}
	}
	_, err = conn.Management().Bind(ctx, &rmq.ExchangeToQueueBindingSpecification{
		SourceExchange:   SpaceExchangeName,
		DestinationQueue: replyQueue.Name(),
		BindingKey:       AdminAgenciesKey,
	})
	if err != nil {
		return nil, BindingError{NodeType: QueueNode, NodeName: queueName}
	}
	return &QueueInfo{QueueName: queueName, RoutingKey: replyAgencyKey, ExchangeName: SpaceExchangeName}, nil
}
