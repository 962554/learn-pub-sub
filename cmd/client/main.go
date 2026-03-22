package main

import (
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/cmd/client/app"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"

	amqp "github.com/rabbitmq/amqp091-go"
)

const ConnectString = "amqp://guest:guest@localhost:5672/"

func main() {
	fmt.Println("Starting Peril client...")

	conn, err := amqp.Dial(ConnectString)
	if err != nil {
		log.Fatalf("could not create amqp connection: %v", err)
	}
	defer conn.Close()

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Printf("could not create a username: %v", err)

		return
	}

	game := gamelogic.NewGameState(username)

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilDirect,
		routing.PauseKey+"."+username,
		routing.PauseKey,
		pubsub.SimpleQueueTypeTransient,
		app.HandlerPause(game),
	)
	if err != nil {
		log.Printf("could not subscribe to pause: %v", err)

		return
	}

	pubCh, err := conn.Channel()
	if err != nil {
		log.Printf("client: could not create publish channel: %v", err)

		return
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		routing.ArmyMovesPrefix+"."+username,
		routing.ArmyMovesPrefix+".*",
		pubsub.SimpleQueueTypeTransient,
		app.HandlerMove(game, pubCh),
	)
	if err != nil {
		log.Printf("could not subscribe to moves: %v", err)

		return
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		routing.WarRecognitionsPrefix,
		routing.WarRecognitionsPrefix+".*",
		pubsub.SimpleQueueTypeDurable,
		app.HandlerWar(game, pubCh),
	)
	if err != nil {
		log.Printf("could not subscribe to war recognitions: %v", err)

		return
	}

	for {
		words := gamelogic.GetInput()
		if len(words) == 0 {
			continue
		}

		switch words[0] {
		case "spawn":
			err := game.CommandSpawn(words)
			if err != nil {
				log.Printf("unable to spawn unit: %v: %s", words, err.Error())

				continue
			}
		case "move":
			move, err := game.CommandMove(words)
			if err != nil {
				log.Printf("unable to move unit: %v: %s", words, err.Error())

				continue
			}

			err = pubsub.PublishJSON(
				pubCh,
				routing.ExchangePerilTopic,
				routing.ArmyMovesPrefix+".username",
				move,
			)
			if err != nil {
				log.Printf("Unable to publish move: %v", err)
			}

			log.Println("move published successfully")
		case "status":
			game.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			if len(words) != 2 {
				log.Println("spam needs the number of messages to spam (max 1023); try again")

				continue
			}

			num, err := strconv.ParseUint(words[1], 10, 10)
			if err != nil {
				log.Printf("error parsing number: %s: %v", words[1], err)

				continue
			}

			for i := range num {
				msg := gamelogic.GetMaliciousLog()
				log.Printf("sending message %d/%d: %s\n", i, num, msg)

				err = app.PublishGameLog(pubCh, routing.ExchangePerilTopic, username, routing.GameLog{
					CurrentTime: time.Now(),
					Username:    username,
					Message:     msg,
				})
				if err != nil {
					log.Printf("error publishing log: %v", err)
				}
			}

		case "quit":
			gamelogic.PrintQuit()

			return
		default:
			log.Println("Invalid command")
		}
	}
}
