package app

import (
	"fmt"
	"log"
	"time"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func HandlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.Acktype {
	return func(r routing.PlayingState) pubsub.Acktype {
		defer fmt.Print("> ")

		gs.HandlePause(r)

		return pubsub.Ack
	}
}

func HandlerMove(
	gs *gamelogic.GameState,
	ch *amqp.Channel,
) func(gamelogic.ArmyMove) pubsub.Acktype {
	return func(move gamelogic.ArmyMove) pubsub.Acktype {
		defer fmt.Print("> ")

		outcome := gs.HandleMove(move)
		switch outcome {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			err := pubsub.PublishJSON(
				ch,
				routing.ExchangePerilTopic,
				routing.WarRecognitionsPrefix+"."+gs.Player.Username,
				gamelogic.RecognitionOfWar{
					Attacker: move.Player,
					Defender: gs.GetPlayerSnap(),
				})
			if err != nil {
				log.Printf("Unable to publish war: %v", err)

				return pubsub.NackRequeue
			}

			return pubsub.Ack
		default:
			return pubsub.NackDiscard
		}
	}
}

func HandlerWar(
	gs *gamelogic.GameState,
	ch *amqp.Channel,
) func(war gamelogic.RecognitionOfWar) pubsub.Acktype {
	return func(war gamelogic.RecognitionOfWar) pubsub.Acktype {
		defer fmt.Print("> ")

		outcome, winner, loser := gs.HandleWar(war)

		gl := routing.GameLog{
			CurrentTime: time.Now(),
			Username:    war.Attacker.Username,
		}

		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon:
			gl.Message = winner + " won a war against " + loser

			err := PublishGameLog(ch, routing.ExchangePerilTopic, gl.Username, gl)
			if err != nil {
				return pubsub.NackRequeue
			}

			return pubsub.Ack
		case gamelogic.WarOutcomeYouWon:
			gl.Message = winner + " won a war against " + loser

			err := PublishGameLog(ch, routing.ExchangePerilTopic, gl.Username, gl)
			if err != nil {
				return pubsub.NackRequeue
			}

			return pubsub.Ack
		case gamelogic.WarOutcomeDraw:
			gl.Message = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)

			err := PublishGameLog(ch, routing.ExchangePerilTopic, gl.Username, gl)
			if err != nil {
				return pubsub.NackRequeue
			}

			return pubsub.Ack
		}

		log.Println("Unknown outcome")

		return pubsub.NackDiscard
	}
}

func PublishGameLog(ch *amqp.Channel, exchange, username string, gamelog routing.GameLog) error {
	err := pubsub.PublishGob(ch, exchange, routing.GameLogSlug+"."+username, gamelog)
	if err != nil {
		return fmt.Errorf("unable to publish gob: %w", err)
	}

	return nil
}
