package node

import (
	"context"
	"errors"
	"github.com/10wvw01/node-scheduler/common/config"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/common/ipc"
	a "github.com/10wvw01/node-scheduler/internal/actor"
	p "github.com/10wvw01/node-scheduler/internal/actor/pb"
	"github.com/10wvw01/node-scheduler/internal/node/discovery"
	"google.golang.org/protobuf/proto"
	"sync"
	"testing"
	"time"
)

type testLink struct {
	a.ActorTransport
	call func(a.Packet) (proto.Message, error)
}

func (l testLink) Request(_ context.Context, _ a.Address, m a.Message) (a.Message, error) {
	q := m.(a.Packet)
	v, e := l.call(q)
	return a.Packet{Body: v, Name: a.Protocol[q.Name].Reply}, e
}
func testNode(t *testing.T, id string) *Node {
	s := config.Read()
	s.App = "../../config/app.json"
	s.Tasks = 1
	n, e := New(s)
	if e != nil {
		t.Fatal(e)
	}
	n.self = &p.NodeRef{NodeId: id, Epoch: c.ID()}
	n.table = discovery.New(discovery.Config{})
	n.table.Scheduling.Timeout = 500
	n.life.init()
	n.ready.Store(true)
	caps := n.required()
	for i := range caps {
		caps[i].SHA = "digest"
	}
	n.routes["r"] = route{Registration: ipc.Registration{Capabilities: caps}}
	return n
}
func sample(n *Node, from *p.NodeRef) *p.RemoteTask {
	f := n.app.Functions[0]
	return &p.RemoteTask{TaskId: c.ID(), AttemptId: c.ID(), AppName: n.app.Name, SoName: f.SO, FuncName: f.Func, Resource: demand(f.Resource.Need()), ConfigDigest: n.app.SHA, ArtifactSha256: "digest", Objs: []*p.ObjRef{{Bucket: "b", ObjectKey: "k", Type: "Sample"}}, Source: &p.SourceContext{Node: from, RuntimeId: "r", ProcessId: "p"}, Route: &p.RoutingContext{Origin: from, Previous: from, VisitedNodes: []string{from.NodeId}, MaxHops: 2}, DeadlineUnixMs: time.Now().Add(2 * time.Second).UnixMilli()}
}
func TestHandoffOnce(t *testing.T) {
	b := testNode(t, "b")
	from := &p.NodeRef{NodeId: "a", Epoch: c.ID()}
	req := sample(b, from)
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.handoff(from, req).State != "TAKEN" {
				t.Error("duplicate")
			}
		}()
	}
	wg.Wait()
	if len(b.tasks) != 1 {
		t.Fatal("queue")
	}
	other := proto.Clone(req).(*p.RemoteTask)
	other.AttemptId = c.ID()
	if b.handoff(from, other).State != "ALREADY_TAKEN" {
		t.Fatal("attempt")
	}
	full := sample(b, from)
	if b.handoff(from, full).Code != "BUSY" {
		t.Fatal("full")
	}
	<-b.tasks
	if b.handoff(from, full).Code != "BUSY" || len(b.tasks) != 0 {
		t.Fatal("rejection replay")
	}
	zero := sample(b, from)
	zero.Route.MaxHops = 0
	loop := sample(b, from)
	loop.Route.VisitedNodes = []string{"a", "b", "a"}
	loop.Route.MaxHops = 3
	loop.Route.HopCount = 2
	for _, r := range []*p.RemoteTask{loop, zero} {
		if b.handoff(from, r).Code != "INVALID_PATH" {
			t.Fatal("loop or hops")
		}
	}
}
func TestResolveBeforeTaken(t *testing.T) {
	n, b, d := testNode(t, "a"), testNode(t, "b"), testNode(t, "c")
	req := sample(n, n.self)
	id := req.TaskId
	if b.handoff(n.self, req).State != "TAKEN" {
		t.Fatal("handoff")
	}
	second := c.ID()
	b.life.jobs[id].next = d.self
	b.life.jobs[id].nextTry = second
	job := &flight{task: req, next: b.self, nextTry: req.AttemptId, state: "TRANSFERRING"}
	n.life.jobs[id] = job
	n.transport = testLink{call: func(q a.Packet) (proto.Message, error) {
		if q.Name != "Task.Resolve" || !proto.Equal(q.To, b.self) {
			return nil, errors.New("unexpected")
		}
		x := q.Body.(*p.Resolve)
		return b.life.resolve(x.TaskId, x.AttemptId), nil
	}}
	complete := func(try string) error {
		x := &p.TaskStatus{TaskId: id, AttemptId: try, State: "SUCCEEDED", Reporter: d.self, Revision: 2}
		_, e := n.task(t.Context(), a.Packet{Name: "Task.Completed", From: d.self, Body: x})
		return e
	}
	if complete(req.AttemptId) == nil {
		t.Fatal("wrong downstream attempt")
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if e := complete(second); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	if job.state != "SUCCEEDED" || n.merge(&p.TaskStatus{TaskId: id, AttemptId: second, Reporter: d.self, Revision: 1, State: "ACCEPTED"}) {
		t.Fatal("regression")
	}
}
func TestTimeoutNotFound(t *testing.T) {
	n, b := testNode(t, "a"), testNode(t, "b")
	r := sample(n, n.self)
	calls, queries := 0, 0
	n.transport = testLink{call: func(q a.Packet) (proto.Message, error) {
		if !proto.Equal(q.To, b.self) {
			t.Fatal("changed target")
		}
		if q.Name == "Task.Handoff" {
			calls++
			return nil, context.DeadlineExceeded
		}
		queries++
		if queries == 2 {
			b.handoff(n.self, r)
		}
		return b.life.resolve(r.TaskId, r.AttemptId), nil
	}}
	if n.transfer(t.Context(), b.self, r).GetState() != "TAKEN" || calls != 1 || queries != 2 {
		t.Fatal(calls, queries)
	}
}
