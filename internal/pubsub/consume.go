package pubsub

import (
	"encoding/json"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType, // an enum to represent "durable" or "transient"
	handler func(T),
) error {
	ach, _, err := DeclareAndBind(conn, exchange, queueName, key, Durable)
	if err != nil {
		return fmt.Errorf("unable to declare and bind queue: %s to exchange: %s: %v", queueName, exchange, err)
	}

	ch, err := ach.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("unable to create go channel of amqp Delivery structs: %v", err)
	}

	go func() {
		var body T
		for msg := range ch {
			if err := json.Unmarshal(msg.Body, &body); err != nil {
				log.Printf("failed to unmarshal data for delivery: %s: %v", msg.MessageId, err)
			}
			handler(body)
			if err := msg.Ack(false); err != nil {
				log.Printf("failed to acknowledge delivery: %s: %v", msg.MessageId, err)
			}
		}
	}()

	return nil
}
