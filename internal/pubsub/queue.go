package pubsub

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType string

const (
	SimpleQueueTypeDurable   SimpleQueueType = "durable"
	SimpleQueueTypeTransient SimpleQueueType = "transient"
)

func DeclareAndBind(
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType, // SimpleQueueType is an "enum" type I made to represent "durable" or "transient"
) (*amqp.Channel, amqp.Queue, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("failed to create channel: %w", err)
	}

	args := amqp.Table{
		"x-dead-letter-exchange": "peril_dlx",
	}

	if err := args.Validate(); err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("failed to validate table: %v: %w", args, err)
	}

	queue, err := ch.QueueDeclare(queueName,
		queueType == SimpleQueueTypeDurable,   // durable
		queueType == SimpleQueueTypeTransient, // autoDelete
		queueType == SimpleQueueTypeTransient, // exclusive
		false,                  // noWait
		args,                   // args
	)
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("failed to declare queue: %s: %w", queueName, err)
	}

	// func (ch *Channel) QueueBind(name, key, exchange string, noWait bool, args Table) error
	err = ch.QueueBind(queueName, key, exchange, false, nil)
	if err != nil {
		return nil, amqp.Queue{}, fmt.Errorf("failed to bind queue: %s: %w", queueName, err)
	}

	return ch, queue, nil
}
