package agency

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"

	rmqhelp "example.com/rabit/internal/rmq"
	"github.com/google/uuid"
	rmq "github.com/rabbitmq/rabbitmq-amqp-go-client/pkg/rabbitmqamqp"
)

const requestKeyPrefix = "request."

const (
	requestPeopleKey    = requestKeyPrefix + "people"
	requestCargoKey     = requestKeyPrefix + "cargo"
	requestSatelliteKey = requestKeyPrefix + "satellite"
)

type Requester struct {
	conn                                   *rmq.AmqpConnection
	replyQueue                             rmqhelp.QueueInfo
	exchangeAddressWithReplyAgencyKey      string
	exchangeAddressWithRequestPeopleKey    rmq.ExchangeAddress
	exchangeAddressWithRequestCargoKey     rmq.ExchangeAddress
	exchangeAddressWithRequestSatteliteKey rmq.ExchangeAddress
	publisher                              *rmq.Publisher
}

func NewRequester(ctx context.Context, conn *rmq.AmqpConnection, replyQueue rmqhelp.QueueInfo) (*Requester, error) {
	exchangeBaseAddress := rmq.ExchangeAddress{
		Exchange: replyQueue.ExchangeName,
		Key:      "",
	}
	exchangeAddressWithRequestPeopleKey := exchangeBaseAddress
	exchangeAddressWithRequestPeopleKey.Key = requestPeopleKey
	exchangeAddressWithRequestCargoKey := exchangeBaseAddress
	exchangeAddressWithRequestCargoKey.Key = requestCargoKey
	exchangeAddressWithRequestSatteliteKey := exchangeBaseAddress
	exchangeAddressWithRequestSatteliteKey.Key = requestSatelliteKey
	publisher, err := conn.NewPublisher(ctx, nil, nil)
	if err != nil {
		return nil, errors.New("failed to create publisher")
	}
	return &Requester{
		conn:                                   conn,
		replyQueue:                             replyQueue,
		exchangeAddressWithReplyAgencyKey:      fmt.Sprintf("/%s/%s/%s", "exchanges", encodePathSegments(replyQueue.ExchangeName), encodePathSegments(replyQueue.RoutingKey)),
		exchangeAddressWithRequestPeopleKey:    exchangeAddressWithRequestPeopleKey,
		exchangeAddressWithRequestCargoKey:     exchangeAddressWithRequestCargoKey,
		exchangeAddressWithRequestSatteliteKey: exchangeAddressWithRequestSatteliteKey,
		publisher:                              publisher,
	}, nil
}

func (r Requester) Close(ctx context.Context) error {
	return r.publisher.Close(ctx)
}

func (r Requester) RequestPeople(ctx context.Context) (*rmq.PublishResult, error) {
	return r.request(ctx, &r.exchangeAddressWithRequestPeopleKey)
}

func (r Requester) RequestCargo(ctx context.Context) (*rmq.PublishResult, error) {
	return r.request(ctx, &r.exchangeAddressWithRequestCargoKey)
}

func (r Requester) RequestSatellite(ctx context.Context) (*rmq.PublishResult, error) {
	return r.request(ctx, &r.exchangeAddressWithRequestSatteliteKey)
}

func (r Requester) request(ctx context.Context, address *rmq.ExchangeAddress) (*rmq.PublishResult, error) {
	requestId := generateRequestId(r.replyQueue.RoutingKey)
	message := rmq.NewMessage([]byte(requestId))
	err := rmq.MessagePropertyToAddress(message, address)
	if err != nil {
		return nil, errors.New("failed to assign address to message")
	}
	message.Properties.ReplyTo = &r.exchangeAddressWithReplyAgencyKey
	message.Properties.CorrelationID = requestId
	slog.Info("Message created", slog.Any("message", message))
	return r.publisher.Publish(ctx, message)
}

func encodePathSegments(input string) string {
	encoded := url.QueryEscape(input)
	return strings.ReplaceAll(encoded, "+", "%20")
}

func generateRequestId(agencyName string) string {
	return agencyName + "-" + uuid.NewString()
}
