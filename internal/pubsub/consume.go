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
	subscribeCh, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return fmt.Errorf(
			"unable to declare and bind queue: %s to exchange: %s: %v",
			queueName,
			exchange,
			err,
		)
	}

	ch, err := subscribeCh.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("unable to create go channel of amqp Delivery structs: %v", err)
	}

	go func() {
		var body T
		for msg := range ch {
			if err := json.Unmarshal(msg.Body, &body); err != nil {
				log.Printf("failed to unmarshal data for delivery: %s: %v", msg.MessageId, err)
			}
			ack := handler(body)
			switch ack {
			case Ack:
				log.Println("Attempting to Ack ...")
				if err := msg.Ack(false); err != nil {
					log.Printf("failed to Ack: %s: %v", msg.MessageId, err)
				}
			case NackRequeue:
				log.Println("Attempting to NackRequeue ...")
				if err := msg.Nack(false, true); err != nil {
					log.Printf("failed to NackRequeue: %s: %v", msg.MessageId, err)
				}
			case NackDiscard:
				log.Println("Attempting to NackDiscard ...")
				if err := msg.Nack(false, false); err != nil {
					log.Printf("failed to NackDiscard: %s: %v", msg.MessageId, err)
				}
			}
		}
	}()

	return nil
}

func SubscribeGob[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType, // an enum to represent "durable" or "transient"
	handler func(T) Acktype,
) error {
	subscribeCh, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return fmt.Errorf(
			"unable to declare and bind queue: %s to exchange: %s: %v",
			queueName,
			exchange,
			err,
		)
	}

	err = subscribeCh.Qos(10, 0, true)
	if err != nil {
		return fmt.Errorf("unable to set QoS count: 10: %v", err)
	}

	ch, err := subscribeCh.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("unable to create go channel of amqp Delivery structs: %v", err)
	}

	go func() {
		var body T

		for msg := range ch {
			buf := bytes.NewBuffer(msg.Body)
			decoder := gob.NewDecoder(buf)
			err := decoder.Decode(&body)
			if err != nil {
				log.Printf("cannot gob decode message: %s: %v", msg.MessageId, err)
			}
			ack := handler(body)
			switch ack {
			case Ack:
				log.Println("Attempting to Ack ...")
				if err := msg.Ack(false); err != nil {
					log.Printf("failed to Ack: %s: %v", msg.MessageId, err)
				}
			case NackRequeue:
				log.Println("Attempting to NackRequeue ...")
				if err := msg.Nack(false, true); err != nil {
					log.Printf("failed to NackRequeue: %s: %v", msg.MessageId, err)
				}
			case NackDiscard:
				log.Println("Attempting to NackDiscard ...")
				if err := msg.Nack(false, false); err != nil {
					log.Printf("failed to NackDiscard: %s: %v", msg.MessageId, err)
				}
			}
		}
	}()

	return nil
}
