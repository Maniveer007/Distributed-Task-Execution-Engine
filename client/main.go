package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"distribution/client/worker"
)

func main() {
	addr        := flag.String("addr",        "localhost:9000", "server address")
	id          := flag.String("id",          "",              "worker ID (required)")
	concurrency := flag.Int("concurrency",    1,               "max parallel chunks this worker handles")
	flag.Parse()

	if *id == "" {
		fmt.Fprintln(os.Stderr, "usage: client -id <worker-id> [-addr <host:port>] [-concurrency N]")
		os.Exit(1)
	}

	w := worker.New(*id, []string{"compute", "io"}, *concurrency)

	if err := w.Connect(*addr); err != nil {
		log.Fatalf("connect: %v", err)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-stop
		log.Printf("[main] shutting down worker %s", *id)
		w.Disconnect()
		os.Exit(0)
	}()

	if err := w.Run(); err != nil {
		log.Printf("[main] worker exited: %v", err)
	}
}
