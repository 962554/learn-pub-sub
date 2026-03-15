package main

import "fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	amqp "github.com/rabbitmq/amqp091-go"
const ConnectString = "amqp://guest:guest@localhost:5672/"
func main() {
	fmt.Println("Starting Peril server...")
	conn, err := amqp.Dial(ConnectString)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	log.Println("Connected to server was successful")
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	signal.Notify(signalChan, os.Kill)
	signal.Notify(signalChan, syscall.SIGTERM)
	s := <-signalChan
	log.Printf("Got signal: %q; shutting down server", s)
	return
}
