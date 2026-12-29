package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/common/ipc"
	aapi "github.com/10wvw01/node-scheduler/internal/actor"
	"github.com/segmentio/kafka-go"
)

var errKafkaUncertain = errors.New("KAFKA_EVENT_OUTCOME_UNCERTAIN")

type kafkaEvent struct {
	Version      string       `json:"version"`
	RequestID    string       `json:"request_id"`
	ConfigDigest string       `json:"config_digest"`
	Event        ipc.EventDTO `json:"event"`
}

func (n *Node) subscribe(ctx context.Context) error {
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	if brokers[0] == "" {
		return errors.New("KAFKA_BROKERS required")
	}
	topic := os.Getenv("KAFKA_EVENT_TOPIC")
	if topic == "" {
		topic = "pool-events-" + n.self.NodeId
	}
	group := "scheduler-" + n.app.Name + "-" + n.self.NodeId
	if v := os.Getenv("KAFKA_EVENT_GROUP"); v != "" {
		group = v
	}
	probe, cancel := context.WithTimeout(ctx, n.s.RPC)
	conn, err := kafka.DialLeader(probe, "tcp", brokers[0], topic, 0)
	cancel()
	if err != nil {
		return err
	}
	conn.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers, Topic: topic, GroupID: group,
		MinBytes: 1, MaxBytes: 4 << 20, MaxWait: 20 * time.Millisecond,
		CommitInterval: 0, StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()
	n.ready.Store(true)
	log.Printf("subscribed kafka topic=%s group=%s", topic, group)
	for ctx.Err() == nil {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		var x kafkaEvent
		if json.Unmarshal(msg.Value, &x) != nil || x.Version != "1" ||
			x.RequestID == "" || string(msg.Key) != x.RequestID ||
			x.ConfigDigest != n.app.SHA || x.Event.AppName != n.app.Name ||
			len(x.Event.Objs) != 1 || !x.Event.Objs[0].Valid() ||
			!x.Event.Source.Valid() || !n.matchesObjectEvent(x.Event) {
			log.Printf("kafka invalid event topic=%s partition=%d offset=%d", msg.Topic, msg.Partition, msg.Offset)
		} else {
			// Runtime registration depends on scheduler readiness. Do not stage
			// until the local capability manifest exists.
			for n.table.Self() == nil {
				if !kafkaPause(ctx) {
					return ctx.Err()
				}
			}
			for {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				gate := make(chan struct{})
				c.Point("T02", "category=%s key=%s", x.Event.Category, x.Event.Objs[0].ObjectKey)
				// No short Event ACK timeout: Kafka already acknowledged storage.
				call, stop := context.WithTimeout(ctx, 30*time.Second)
				_, err = n.transport.Request(call, aapi.Address{NodeID: n.self.NodeId, ActorName: aapi.Event}, event{x.Event, gate})
				stop()
				close(gate)
				if err == nil {
					log.Printf("kafka staged request=%s partition=%d offset=%d", x.RequestID, msg.Partition, msg.Offset)
					break
				}
				if err.Error() != "STAGING_FULL" {
					// A timed-out actor request has an uncertain outcome. Do not
					// blindly re-stage it in this process.
					return fmt.Errorf("%w: request=%s offset=%d: %v", errKafkaUncertain, x.RequestID, msg.Offset, err)
				}
				log.Printf("STAGING_FULL request=%s offset=%d", x.RequestID, msg.Offset)
				if !kafkaPause(ctx) {
					return ctx.Err()
				}
			}
		}
		// Commit only after staging (or an explicitly logged malformed record).
		// Retry the commit, never the already staged event.
		for {
			call, stop := context.WithTimeout(ctx, n.s.RPC)
			err = reader.CommitMessages(call, msg)
			stop()
			if err == nil {
				break
			}
			log.Printf("kafka commit offset=%d error=%v", msg.Offset, err)
			if !kafkaPause(ctx) {
				return ctx.Err()
			}
		}
	}
	return ctx.Err()
}

// The event must match the canonical app configuration, not just its digest.
func (n *Node) matchesObjectEvent(ev ipc.EventDTO) bool {
	if len(ev.Objs) != 1 {
		return false
	}
	for _, obj := range n.app.Objects {
		if obj.Type == ev.Objs[0].Type && obj.Event.Category == ev.Category && obj.Event.Type == ev.Type {
			return true
		}
	}
	return false
}

func kafkaPause(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(100 * time.Millisecond):
		return true
	}
}
