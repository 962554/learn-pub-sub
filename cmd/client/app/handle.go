package app

import (
	"fmt"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
)

func HandlerPause(gs *gamelogic.GameState) func(routing.PlayingState) {
	return func(r routing.PlayingState) {
		defer fmt.Print("> ")
		gs.HandlePause(r)
	}
}

func HandlerMove(gs *gamelogic.GameState) func(gamelogic.ArmyMove) {
	return func(r gamelogic.ArmyMove) {
		defer fmt.Print("> ")
		gs.HandleMove(r)
	}
}
