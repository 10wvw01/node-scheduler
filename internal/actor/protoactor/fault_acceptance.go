//go:build acceptance

package protoactor

import (
	"log"
	"os"
	"time"
)

// The acceptance image can hold or drop the reply after the task has been staged.
func faultReply(kind string, send func()) {
	if kind == "HandoffAck" {
		switch os.Getenv("TEST_HANDOFF_ACK") {
		case "drop":
			log.Print("handoff_ack=dropped")
			return
		case "delay":
			log.Print("handoff_ack=delayed")
			time.AfterFunc(350*time.Millisecond, send)
			return
		}
	}
	send()
}
