package node

import (
	"context"
	"errors"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/common/ipc"
	a "github.com/10wvw01/node-scheduler/internal/actor"
	p "github.com/10wvw01/node-scheduler/internal/actor/pb"
	"google.golang.org/protobuf/proto"
	"log"
	"sync"
	"time"
)

type attempt struct{ id, try string }
type receipt struct {
	ack   *p.HandoffAck
	until int64
}
type flight struct {
	task    *p.RemoteTask
	next    *p.NodeRef
	nextTry string
	status  *p.TaskStatus
	state   string
}
type lifecycle struct {
	sync.Mutex
	jobs    map[string]*flight
	replies map[attempt]receipt
	rounds  map[string]*round
}
type round struct{ next, pending int }

func (l *lifecycle) init() {
	l.jobs = map[string]*flight{}
	l.replies = map[attempt]receipt{}
	l.rounds = map[string]*round{}
}
func (l *lifecycle) sweep() {
	l.Lock()
	defer l.Unlock()
	cut := time.Now().Add(-10 * time.Minute).UnixMilli()
	for k, r := range l.replies {
		if r.until < cut {
			delete(l.replies, k)
		}
	}
	for k, r := range l.jobs {
		if r.task.DeadlineUnixMs < time.Now().UnixMilli() && r.state == "DELEGATED" && r.task.AttemptId == "" {
			r.state = "UNKNOWN"
			log.Printf("UNKNOWN task=%s next=%v attempt=%s", k, r.next, r.nextTry)
		}
		if r.task.DeadlineUnixMs < cut {
			delete(l.jobs, k)
		}
	}
}
func (n *Node) task(ctx context.Context, msg a.Message) (a.Message, error) {
	q := msg.(a.Packet)
	defer n.table.Touch(q.From)
	out := a.Packet{Name: a.Protocol[q.Name].Reply}
	switch x := q.Body.(type) {
	case *p.RemoteTask:
		out.Body = n.handoff(q.From, x)
	case *p.Resolve:
		if x.TaskId == "" || x.AttemptId == "" {
			return nil, errors.New("INVALID_PAYLOAD")
		}
		out.Body = n.life.resolve(x.TaskId, x.AttemptId)
	case *p.TaskStatus:
		if !proto.Equal(x.Reporter, q.From) || x.Revision == 0 || x.AttemptId == "" || !(q.Name == "Task.Accepted" && x.State == "ACCEPTED" || q.Name == "Task.Completed" && terminal(x.State)) {
			return nil, errors.New("INVALID_PAYLOAD")
		}
		if !n.verify(ctx, x) {
			log.Printf("unverified=%v", x)
			return nil, errors.New("UNVERIFIED")
		}
		n.merge(x)
		out.Body = &p.StatusAck{TaskId: x.TaskId, Revision: x.Revision}
	case *p.Callback:
		ev := x.Event
		if ev.GetAppName() != n.app.Name || x.MessageId == "" || len(ev.Objs) != 1 || !original(ev.Source).Valid() || !proto.Equal(ev.Source.Node, n.self) {
			return nil, errors.New("SOURCE_GONE")
		}
		m := ipc.MessageWire{Capability: ipc.Capability{SO: x.SoName, Func: x.FuncName, SHA: x.ArtifactSha256, Builder: true}, MessageID: x.MessageId, AppName: ev.AppName, Category: ev.Category, Type: ev.Type, Attach: x.AttachObjs, Source: original(ev.Source), Objs: objects(ev.Objs)}
		code := "OK"
		if e := n.deliver(ctx, m); e != nil {
			code = e.Error()
		}
		out.Body = &p.MessageAck{MessageId: x.MessageId, Code: code}
	default:
		return nil, errors.New("INVALID_PAYLOAD")
	}
	return out, nil
}
func (n *Node) validate(from *p.NodeRef, t *p.RemoteTask) (c.TaskInstance, string) {
	var local c.TaskInstance
	r := t.Route
	path := r.GetVisitedNodes()
	if t.TaskId == "" || t.AttemptId == "" || len(path) == 0 || r.Origin.GetNodeId() != path[0] || r.Origin.GetEpoch() == "" || !proto.Equal(r.Previous, from) || path[len(path)-1] != from.NodeId || int(r.HopCount) != len(path)-1 || r.HopCount >= r.MaxHops {
		return local, "INVALID_PATH"
	}
	seen := map[string]bool{n.self.NodeId: true}
	for _, id := range path {
		if id == "" || seen[id] {
			return local, "INVALID_PATH"
		}
		seen[id] = true
	}
	if t.DeadlineUnixMs <= time.Now().UnixMilli() {
		return local, "REQUEST_EXPIRED"
	}
	if t.ConfigDigest != n.app.SHA || t.AppName != n.app.Name || t.ArtifactSha256 == "" || t.ArtifactSha256 != n.sha(t.SoName, t.FuncName, false) || !original(t.Source).Valid() || len(t.Objs) != 1 || !objects(t.Objs)[0].Valid() {
		return local, "INVALID_DEFINITION"
	}
	for _, f := range n.app.Functions {
		if f.SO == t.SoName && f.Func == t.FuncName && proto.Equal(demand(f.Resource.Need()), t.Resource) {
			local = c.TaskInstance{TaskID: t.TaskId, AppName: t.AppName, FuncName: t.FuncName, Definition: c.FunctionDefinition{SO: f.SO, Func: f.Func, Resource: f.Resource}, Artifact: c.Artifact{Platform: c.Local(), SHA: t.ArtifactSha256}, Source: original(t.Source), Objs: objects(t.Objs), DeadlineUnixMS: t.DeadlineUnixMs}
			return local, ""
		}
	}
	return local, "INVALID_DEFINITION"
}
func (n *Node) handoff(from *p.NodeRef, t *p.RemoteTask) *p.HandoffAck {
	k := attempt{t.TaskId, t.AttemptId}
	l := &n.life
	n.batch.Lock()
	defer n.batch.Unlock()
	l.Lock()
	defer l.Unlock()
	if old, ok := l.replies[k]; ok {
		return old.ack
	}
	ack := &p.HandoffAck{TaskId: k.id, AttemptId: k.try, State: "REJECTED"}
	l.replies[k] = receipt{ack, max(t.DeadlineUnixMs, time.Now().UnixMilli())}
	if l.jobs[k.id] != nil {
		ack.State = "ALREADY_TAKEN"
		return ack
	}
	local, code := n.validate(from, t)
	if code != "" {
		ack.Code = code
		return ack
	}
	if !n.ready.Load() || len(n.tasks) == cap(n.tasks) {
		ack.Code = "BUSY"
		return ack
	}
	task := proto.Clone(t).(*p.RemoteTask)
	task.Route.VisitedNodes = append(task.Route.VisitedNodes, n.self.NodeId)
	task.Route.HopCount++
	l.jobs[k.id] = &flight{task: task, state: "STAGED"}
	n.tasks <- Work{Task: local, remote: task}
	ack.State = "TAKEN"
	log.Printf("taken=%s attempt=%s path=%v", k.id, k.try, task.Route.VisitedNodes)
	return ack
}
func (l *lifecycle) resolve(id, try string) *p.ResolveReply {
	l.Lock()
	defer l.Unlock()
	ack := l.replies[attempt{id, try}].ack
	if ack == nil {
		ack = &p.HandoffAck{TaskId: id, AttemptId: try, State: "NOT_FOUND"}
	}
	r := &p.ResolveReply{Ack: ack}
	if job := l.jobs[id]; job != nil && job.task.AttemptId == try {
		r.Next = job.next
		r.NextAttemptId = job.nextTry
		r.Status = job.status
	}
	return r
}
func terminal(state string) bool { return state == "SUCCEEDED" || state == "FAILED" }
func (n *Node) verify(ctx context.Context, x *p.TaskStatus) bool {
	l := &n.life
	l.Lock()
	job := l.jobs[x.TaskId]
	if job == nil || !proto.Equal(job.task.Route.Origin, n.self) {
		l.Unlock()
		return false
	}
	next, try, limit := job.next, job.nextTry, job.task.Route.MaxHops
	if s := job.status; s != nil && proto.Equal(s.Reporter, x.Reporter) && s.AttemptId == x.AttemptId {
		l.Unlock()
		return true
	}
	l.Unlock()
	visited := map[string]bool{n.self.NodeId: true}
	for i := uint32(0); i < limit && next != nil && try != ""; i++ {
		if visited[next.NodeId] {
			return false
		}
		visited[next.NodeId] = true
		if proto.Equal(next, x.Reporter) {
			return try == x.AttemptId
		}
		r := n.query(ctx, next, x.TaskId, try)
		if r == nil || r.Ack.State != "TAKEN" {
			return false
		}
		next, try = r.Next, r.NextAttemptId
	}
	return false
}
func (n *Node) merge(x *p.TaskStatus) bool {
	l := &n.life
	l.Lock()
	defer l.Unlock()
	job := l.jobs[x.TaskId]
	if job == nil {
		return false
	}
	if old := job.status; old != nil && (terminal(old.State) || !proto.Equal(old.Reporter, x.Reporter) || old.Revision >= x.Revision) {
		return false
	}
	job.status = x
	job.state = x.State
	if terminal(x.State) && proto.Equal(job.task.Route.Origin, n.self) {
		c.Point("T18", "task=%s state=%s code=%s executor=%s attempt=%s", x.TaskId, x.State, x.Code, x.Reporter.NodeId, x.AttemptId)
	}
	return true
}
func (n *Node) publish(ctx context.Context, t *p.RemoteTask, state, code string, rev uint64) {
	s := &p.TaskStatus{TaskId: t.TaskId, AttemptId: t.AttemptId, Reporter: n.self, Revision: rev, State: state, Code: code}
	if !n.merge(s) || proto.Equal(n.self, t.Route.Origin) {
		return
	}
	name := "Task.Accepted"
	if terminal(state) {
		name = "Task.Completed"
	}
	n.busy.Add(1)
	go func() {
		defer n.busy.Add(-1)
		for {
			v, e := n.request(ctx, t.Route.Origin, name, s)
			if e == nil {
				ack := v.(*p.StatusAck)
				if ack.TaskId == s.TaskId && ack.Revision == s.Revision {
					return
				}
			}
			if time.Now().UnixMilli() > t.DeadlineUnixMs {
				log.Printf("status_unconfirmed=%v err=%v", s, e)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
	}()
}
