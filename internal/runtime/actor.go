package runtime

import (
	"github.com/10wvw01/node-scheduler/common/ipc"
	api "github.com/10wvw01/node-scheduler/pkg/taskapi"
	"sync"
	"time"
)

type receipt struct {
	done  chan struct{}
	ack   ipc.MessageAck
	until time.Time
}
type Adapter struct {
	Build    func(ipc.MessageWire) (any, error)
	mu       sync.Mutex
	seen     map[string]*receipt
	TTL      time.Duration
	finished []string
	After    func(api.Message, time.Time)
	Handler  func(string) api.Actor
}

func (a *Adapter) Deliver(m ipc.MessageWire, pid string) ipc.MessageAck {
	ack := ipc.MessageAck{ID: m.MessageID}
	if m.Source.ProcessID != pid || pid == "" || m.MessageID == "" {
		ack.Reason = "PROCESS_OFFLINE"
		return ack
	}
	a.mu.Lock()
	if a.seen == nil {
		a.seen = map[string]*receipt{}
	}
	now := time.Now()
	for len(a.finished) > 0 {
		id := a.finished[0]
		if now.Before(a.seen[id].until) {
			break
		}
		delete(a.seen, id)
		a.finished = a.finished[1:]
	}
	if r := a.seen[m.MessageID]; r != nil {
		a.mu.Unlock()
		<-r.done
		return r.ack
	}
	if len(a.seen) >= 10000 {
		a.mu.Unlock()
		ack.Reason = "QUEUE_FULL"
		return ack
	}
	r := &receipt{done: make(chan struct{})}
	a.seen[m.MessageID] = r
	a.mu.Unlock()
	ack = a.invoke(m)
	a.mu.Lock()
	r.ack = ack
	r.until = time.Now().Add(a.TTL)
	a.finished = append(a.finished, m.MessageID)
	close(r.done)
	a.mu.Unlock()
	return ack
}
func (a *Adapter) invoke(m ipc.MessageWire) (ack ipc.MessageAck) {
	ack.ID = m.MessageID
	defer func() {
		if recover() != nil {
			ack.OK = false
		}
	}()
	msg := api.Message{Pid: &api.PID{ProcessID: m.Source.ProcessID}, Objs: []*api.ObjRef{}}
	ack.Reason = "BUILDER_PANIC"
	v, err := a.Build(m)
	if err != nil || v == nil {
		ack.Reason = "MESSAGE_BUILD_FAILED"
		return
	}
	msg.Msg = v
	if m.Attach {
		for i := range m.Objs {
			msg.Objs = append(msg.Objs, &m.Objs[i])
		}
	}
	ack.Reason = "ACTOR_PANIC"
	a.Handler(m.Source.ProcessID).OnMessage(msg)
	if a.After != nil {
		a.After(msg, time.Now())
	}
	ack.Reason = ""
	ack.OK = true
	return
}
