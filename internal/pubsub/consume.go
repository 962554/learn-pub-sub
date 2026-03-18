package pubsub

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Acktype int

const (
	Ack Acktype = iota
	NackRequeue
	NackDiscard
)

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType, // an enum to represent "durable" or "transient"
	handler func(T) Acktype,
) error {
	return subscribe(
		conn,
		exchange,
		queueName,
		key,
		queueType,
		handler,
		func(b []byte) (T, error) {
			var body T

			err := json.Unmarshal(b, &body)
			if err != nil {
				return body, fmt.Errorf("failed to unmarshal data: %w", err)
			}

			return body, nil
		})
}

func SubscribeGob[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType, // an enum to represent "durable" or "transient"
	handler func(T) Acktype,
) error {
	return subscribe(
		conn,
		exchange,
		queueName,
		key,
		queueType,
		handler,
		func(b []byte) (T, error) {
			var body T

			buf := bytes.NewBuffer(b)
			decoder := gob.NewDecoder(buf)

			err := decoder.Decode(&body)
			if err != nil {
				return body, fmt.Errorf("cannot gob decode message: %w", err)
			}

			return body, nil
		})
}

func subscribe[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	simpleQueueType SimpleQueueType,
	handler func(T) Acktype,
	unmarshaller func([]byte) (T, error),
) error {
	subscribeCh, _, err := DeclareAndBind(conn, exchange, queueName, key, simpleQueueType)
	if err != nil {
		return fmt.Errorf(
			"unable to declare and bind queue: %s to exchange: %s: %w",
			queueName,
			exchange,
			err,
		)
	}

	err = subscribeCh.Qos(10, 0, true)
	if err != nil {
		return fmt.Errorf("unable to set QoS count: 10: %w", err)
	}

	ch, err := subscribeCh.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("unable to create go channel of amqp Delivery structs: %w", err)
	}

	go func() {
		var (
			body T
			err  error
		)

		for msg := range ch {
			body, err = unmarshaller(msg.Body)
			if err != nil {
				log.Printf("cannot unmarshal message: %s: %v", msg.MessageId, err)
			}

			ack := handler(body)
			switch ack {
			case Ack:
				log.Println("Attempting to Ack ...")

				err := msg.Ack(false)
				if err != nil {
					log.Printf("failed to Ack: %s: %v", msg.MessageId, err)
				}
			case NackRequeue:
				log.Println("Attempting to NackRequeue ...")

				err := msg.Nack(false, true)
				if err != nil {
					log.Printf("failed to NackRequeue: %s: %v", msg.MessageId, err)
				}
			case NackDiscard:
				log.Println("Attempting to NackDiscard ...")

				err := msg.Nack(false, false)
				if err != nil {
					log.Printf("failed to NackDiscard: %s: %v", msg.MessageId, err)
				}
			}
		}
	}()

	return nil
}
