package main

import (
	"context"
	"github.com/10wvw01/node-scheduler/common/config"
	"github.com/10wvw01/node-scheduler/internal/node"
	"log"
	"os/signal"
	"syscall"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	n, e := node.New(config.Read())
	if e != nil {
		log.Fatal(e)
	}
	if e = n.Run(ctx); e != nil {
		log.Fatal(e)
	}
}
