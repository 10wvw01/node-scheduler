//go:build acceptance

package runtime

import (
	"github.com/10wvw01/node-scheduler/internal/runtime/taskqueue"
	"log"
	"os"
	"time"
)

// Only the acceptance binary can park workers and occupy the actual queue.
func (r *Runtime) barrier() <-chan struct{} {
	if os.Getenv("QUEUE_BARRIER") != "1" {
		return nil
	}
	q := r.Manager.Q.(taskqueue.Queue)
	for range cap(q) {
		q <- "barrier"
	}
	log.Print("queue_barrier=full")
	released := make(chan struct{})
	go func() {
		for {
			if _, e := os.Stat("/tmp/release"); e == nil {
				for range cap(q) {
					<-q
				}
				close(released)
				log.Print("queue_barrier=released")
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()
	return released
}
