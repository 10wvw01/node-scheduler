package node

import (
	"context"
	"errors"
	"github.com/10wvw01/node-scheduler/common/app"
	"github.com/10wvw01/node-scheduler/common/config"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/common/ipc"
	m "github.com/10wvw01/node-scheduler/common/model"
	a "github.com/10wvw01/node-scheduler/internal/actor"
	p "github.com/10wvw01/node-scheduler/internal/actor/pb"
	"github.com/10wvw01/node-scheduler/internal/platform/timing"
	"google.golang.org/protobuf/proto"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

type Stager struct {
	s               config.Service
	app             *app.App
	tasks, messages chan Work
	missed          atomic.Uint64
	batch           sync.Mutex
	prepare         func(*Work) error
}

// Each input is staged atomically. A batch larger than the entire queue
// can never succeed, even after every worker becomes idle.
func validateStaging(s config.Service, a *app.App) error {
	for _, obj := range a.Objects {
		ev := obj.Event
		count, limit := 0, s.Tasks
		if ev.Category == "task" {
			for _, f := range a.Functions {
				if f.Matches(ev.Category, ev.Type) {
					count++
				}
			}
		} else {
			limit = s.Messages
			for _, f := range a.Messages {
				if f.Matches(ev.Category, ev.Type) {
					count++
				}
			}
		}
		if count > limit {
			return errors.New("STAGING_CAPACITY_TOO_SMALL: " + obj.Type)
		}
	}
	return nil
}

func NewStager(s config.Service, app *app.App) *Stager {
	return &Stager{s: s, app: app, tasks: make(chan Work, s.Tasks), messages: make(chan Work, s.Messages)}
}
func (n *Stager) Tasks() <-chan Work    { return n.tasks }
func (n *Stager) Messages() <-chan Work { return n.messages }
func (n *Stager) Missed() uint64        { return n.missed.Load() }

type Work struct {
	gate    <-chan struct{}
	Task    c.TaskInstance
	Message ipc.MessageWire
	remote  *p.RemoteTask
}
type event struct {
	ev   ipc.EventDTO
	gate <-chan struct{}
}

func (event) Kind() string { return "EVENT" }
func (n *Node) event(ctx context.Context, msg a.Message) (a.Message, error) {
	x := msg.(event)
	return x, n.Stage(ctx, x.ev, x.gate)
}
func (n *Stager) Stage(ctx context.Context, ev ipc.EventDTO, gate <-chan struct{}) error {
	if ev.AppName != n.app.Name || ev.Type == "" || !ev.Source.Valid() || len(ev.Objs) != 1 || !ev.Objs[0].Valid() {
		return errors.New("INVALID_EVENT")
	}
	var batch []Work
	q := n.tasks
	switch ev.Category {
	case "task":
		for _, f := range n.app.Functions {
			if f.Matches(ev.Category, ev.Type) {
				t := c.TaskInstance{TaskID: c.ID(), AppName: ev.AppName, FuncName: f.Func, Objs: []m.ObjRef{ev.Objs[0]}, Source: ev.Source, Definition: c.FunctionDefinition{SO: f.SO, Func: f.Func, Resource: f.Resource}, Artifact: c.Artifact{Platform: c.Local()}, DeadlineUnixMS: time.Now().Add(5 * time.Second).UnixMilli()}
				batch = append(batch, Work{gate: gate, Task: t})
			}
		}
	case "actor":
		q = n.messages
		for _, f := range n.app.Messages {
			if f.Matches(ev.Category, ev.Type) {
				batch = append(batch, Work{gate: gate, Message: ipc.MessageWire{Capability: ipc.Capability{SO: f.SO, Func: f.Func, Builder: true}, Category: ev.Category, Type: ev.Type, Attach: *f.Attach, MessageID: c.ID(), AppName: ev.AppName, Source: ev.Source, Objs: []m.ObjRef{ev.Objs[0]}}})
			}
		}
	default:
		return errors.New("INVALID_EVENT")
	}
	if len(batch) == 0 {
		n.missed.Add(1)
		return nil
	}
	n.batch.Lock()
	defer n.batch.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(batch) > cap(q)-len(q) {
		return errors.New("STAGING_FULL")
	}
	if n.prepare != nil {
		for i := range batch {
			if e := n.prepare(&batch[i]); e != nil {
				return e
			}
		}
	}
	for _, w := range batch {
		q <- w
	}
	return nil
}
func source(s m.SourceContext) *p.SourceContext {
	return &p.SourceContext{Node: &p.NodeRef{NodeId: s.Node.NodeID, Epoch: s.Node.Epoch}, RuntimeId: s.RuntimeID, ProcessId: s.ProcessID}
}
func original(s *p.SourceContext) m.SourceContext {
	return m.SourceContext{Node: m.NodeRef{NodeID: s.GetNode().GetNodeId(), Epoch: s.GetNode().GetEpoch()}, RuntimeID: s.GetRuntimeId(), ProcessID: s.GetProcessId()}
}
func refs(objs []m.ObjRef) (v []*p.ObjRef) {
	for _, o := range objs {
		v = append(v, &p.ObjRef{Bucket: o.Bucket, ObjectKey: o.ObjectKey, Type: o.Type})
	}
	return
}
func objects(objs []*p.ObjRef) (v []m.ObjRef) {
	for _, o := range objs {
		v = append(v, m.ObjRef{Bucket: o.GetBucket(), ObjectKey: o.GetObjectKey(), Type: o.GetType()})
	}
	return
}
func (n *Node) sha(so, fn string, builder bool) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, r := range n.routes {
		for _, cap := range r.Capabilities {
			if cap.SO == so && cap.Func == fn && cap.Builder == builder {
				return cap.SHA
			}
		}
	}
	return ""
}
func (n *Node) prepareWork(w *Work) error {
	if w.Task.TaskID == "" {
		msg := &w.Message
		msg.SHA = n.sha(msg.SO, msg.Func, true)
		if msg.SHA == "" {
			return errors.New("INVALID_EVENT")
		}
		return nil
	}
	t := &w.Task
	t.Artifact.SHA = n.sha(t.Definition.SO, t.FuncName, false)
	if t.Artifact.SHA == "" {
		return errors.New("INVALID_EVENT")
	}
	limit := n.table.Scheduling.Hops
	if limit == 0 {
		limit = uint32(len(n.table.Members(true)))
	}
	route := &p.RoutingContext{Origin: n.self, Previous: n.self, VisitedNodes: []string{n.self.NodeId}, MaxHops: limit}
	w.remote = &p.RemoteTask{TaskId: t.TaskID, AppName: t.AppName, SoName: t.Definition.SO, FuncName: t.FuncName, ConfigDigest: n.app.SHA, ArtifactSha256: t.Artifact.SHA, Resource: demand(t.Definition.Resource.Need()), Objs: refs(t.Objs), Source: source(t.Source), Route: route, DeadlineUnixMs: t.DeadlineUnixMS}
	c.Point("T03", "task=%s input=%s max_hops=%d", t.TaskID, t.Objs[0].ObjectKey, limit)
	return nil
}
func (n *Node) worker(ctx context.Context, q <-chan Work) {
	for {
		select {
		case <-ctx.Done():
			return
		case w := <-q:
			if w.gate != nil {
				select {
				case <-ctx.Done():
					return
				case <-w.gate:
				}
			}
			n.busy.Add(1)
			if w.Task.TaskID != "" {
				w.Task.T[7] = timing.Now()
				n.schedule(ctx, w)
			} else {
				e := n.deliver(ctx, w.Message)
				log.Printf("callback=%s output=%s source=%+v result=%v", w.Message.MessageID, w.Message.Objs[0].ObjectKey, w.Message.Source, e)
			}
			n.busy.Add(-1)
		}
	}
}
func (n *Node) deliver(ctx context.Context, msg ipc.MessageWire) error {
	to := source(msg.Source).Node
	if to.NodeId != n.self.NodeId {
		cb := &p.Callback{MessageId: msg.MessageID, SoName: msg.SO, FuncName: msg.Func, ArtifactSha256: msg.SHA, AttachObjs: msg.Attach, Event: &p.EventDTO{AppName: msg.AppName, Category: msg.Category, Type: msg.Type, Objs: refs(msg.Objs), Source: source(msg.Source)}}
		v, e := n.request(ctx, to, "Task.Callback", cb)
		if e != nil {
			return e
		}
		ack := v.(*p.MessageAck)
		if ack.MessageId != msg.MessageID {
			return errors.New("INVALID_RESPONSE")
		}
		if ack.Code != "OK" {
			return errors.New(ack.Code)
		}
		return nil
	}
	c.Point("T15", "message=%s output=%s", msg.MessageID, msg.Objs[0].ObjectKey)
	if !proto.Equal(to, n.self) {
		return errors.New("SOURCE_GONE")
	}
	id := c.RuntimeIdentity{SchedulerEpoch: to.Epoch, RuntimeID: msg.Source.RuntimeID, ProcessID: msg.Source.ProcessID}
	valid := false
	for _, rule := range n.app.Messages {
		if rule.Matches(msg.Category, msg.Type) && rule.SO == msg.SO && rule.Func == msg.Func && *rule.Attach == msg.Attach {
			valid = true
		}
	}
	endpoint := n.endpoint(id)
	if endpoint == "" {
		return errors.New("SOURCE_GONE")
	}
	if !valid || msg.SHA == "" || msg.SHA != n.digest(id, msg.SO, msg.Func, true) {
		return errors.New("INVALID_MESSAGE")
	}
	var ack ipc.MessageAck
	ctx, cancel := context.WithTimeout(ctx, n.s.Message)
	defer cancel()
	if e := ipc.Call(ctx, n.s, endpoint, ipc.Request("MESSAGE_DELIVER", msg.AppName, msg), &ack); e != nil {
		return e
	}
	if ack.ID != msg.MessageID {
		return errors.New("INVALID_RESPONSE")
	}
	if !ack.OK {
		return errors.New(ack.Reason)
	}
	return nil
}
