package node

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/10wvw01/node-scheduler/common/app"
	"github.com/10wvw01/node-scheduler/common/config"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/common/ipc"
	aapi "github.com/10wvw01/node-scheduler/internal/actor"
	"github.com/10wvw01/node-scheduler/internal/node/noderesource"
	"github.com/10wvw01/node-scheduler/internal/node/scheduler"
	"github.com/10wvw01/node-scheduler/internal/node/scheduler/scoring"
	"github.com/10wvw01/node-scheduler/internal/platform/timing"
	"github.com/10wvw01/node-scheduler/internal/resource"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type route struct {
	ipc.Registration
	id c.RuntimeIdentity
}
type Node struct {
	*Stager
	ledger    *noderesource.Ledger
	scheduler *scheduler.Scheduler

	mu     sync.Mutex
	routes map[string]route
	ready  atomic.Bool
	busy   atomic.Int64

	cluster
}

func New(s config.Service) (*Node, error) {
	a, e := app.Load(s.App)
	if e != nil {
		return nil, e
	}
	n := &Node{Stager: NewStager(s, a), ledger: noderesource.New(resource.Standard()), routes: map[string]route{}}
	n.scheduler = &scheduler.Scheduler{L: n.ledger, D: n, S: scoring.Default{}, Limits: s.Limits}
	log.Printf("app=%s config_sha256=%s scheduler_epoch=%s", a.Name, a.SHA, n.ledger.Epoch())
	return n, nil
}
func (n *Node) handle(_ ipc.Link, f ipc.Frame) (any, error) {
	if f.AppName != n.app.Name {
		return nil, errors.New("APP_SCOPE_MISMATCH")
	}
	bad := errors.New("INVALID_ARGUMENT")
	switch f.Type {
	case "NODE_HELLO":
		return ipc.Hello{NodeID: n.self.NodeId, SHA: n.app.SHA, Required: n.required(), Epoch: n.ledger.Epoch(), App: n.app.Name, Ready: n.ready.Load()}, nil
	case "REGISTER_RUNTIME":
		var reg ipc.Registration
		if f.Decode(&reg) != nil || reg.ID == "" || filepath.Base(reg.ID) != reg.ID || reg.Instance == "" || reg.Platform != c.Local() || reg.Workers <= 0 || reg.Capacity <= 0 || filepath.Dir(reg.Endpoint) != n.s.Dir+"/runtime" || filepath.Clean(reg.Endpoint) != reg.Endpoint {
			return nil, bad
		}
		if !n.accepts(reg.Capabilities) || !n.manifest(reg.Capabilities) {
			return nil, errors.New("CAPABILITY_MISMATCH")
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if old, ok := n.routes[reg.ID]; ok && old.Instance != reg.Instance {
			for _, v := range n.ledger.Views() {
				if v.RuntimeIdentity == old.id && v.State != "OFFLINE" {
					return nil, errors.New("RUNTIME_CONFLICT")
				}
			}
			n.ledger.Retire(old.id, true)
		}
		id := n.ledger.Register(reg.ID)
		n.routes[reg.ID] = route{reg, id}
		log.Printf("runtime=%+v endpoint=%s", id, reg.Endpoint)
		return ipc.Registered{RuntimeIdentity: id, Interval: int64(100 * time.Millisecond)}, nil
	case "RESOURCE_REPORT":

		var s c.Snapshot
		if f.Decode(&s) != nil || s.Platform != c.Local() || s.Workers <= 0 || s.Limit.Queue <= 0 || s.Used.CPU < 0 || s.Used.Memory < 0 || s.Used.Queue < 0 {
			return nil, bad
		}
		for _, x := range s.Active {
			if x.Task.Target != s.RuntimeIdentity || !x.ValidAck() {
				return nil, bad
			}
		}
		if len(s.Groups) == 0 || s.Limit.CPU <= 0 || s.Limit.Memory <= 0 {
			return nil, bad
		}
		seen := map[string]bool{}
		for i, g := range s.Groups {
			parent := ""
			if i+1 < len(s.Groups) {
				parent = s.Groups[i+1].GroupID
			}
			if seen[g.GroupID] || g.GroupID == "" || g.ParentGroupID != parent || g.Used.CPU < 0 || g.Used.Memory < 0 || g.Limit.CPU < 0 || g.Limit.Memory < 0 {
				return nil, bad
			}
			seen[g.GroupID] = true
		}
		if s.Sequence == 1 || s.Sequence%100 == 0 {
			log.Printf("sample=%d id=%+v groups=%+v slots=%d", s.Sequence, s.RuntimeIdentity, s.Groups, s.Limit.Queue-s.Used.Queue)
		}
		return nil, n.ledger.Report(s)
	case "TASK_STATUS":
		var x c.DispatchResult
		if f.Decode(&x) != nil || !x.ValidAck() || !x.Accepted {
			return nil, bad
		}
		n.ledger.Update(x)
		return nil, nil
	case "RETIRE_RUNTIME":
		var q ipc.Retire
		if f.Decode(&q) != nil || !n.ledger.Retire(q.RuntimeIdentity, q.Exit) {
			return nil, bad
		}
		log.Printf("retire=%s exit=%t", q.ProcessID, q.Exit)
		return nil, nil
	}
	return nil, errors.New("UNKNOWN_MESSAGE_TYPE")
}
func (n *Node) endpoint(id c.RuntimeIdentity) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	r := n.routes[id.RuntimeID]
	if r.id != id {
		return ""
	}
	return r.Endpoint
}
func (n *Node) Dispatch(ctx context.Context, id c.RuntimeIdentity, t c.TaskInstance) (x c.DispatchResult, e error) {
	start := time.Now()
	log.Printf("metric=schedule ns=%d task=%s target=%s", timing.Now()-t.T[7], t.TaskID, id.ProcessID)
	t.Artifact.SHA = n.digest(id, t.Definition.SO, t.FuncName, false)
	if t.Artifact.SHA == "" {
		return x, errors.New("CAPABILITY_MISMATCH")
	}
	c.Point("T08", "task=%s", t.TaskID)
	e = ipc.Call(ctx, n.s, n.endpoint(id), ipc.Request("TASK_DISPATCH", n.app.Name, ipc.Task(t)), &x)
	log.Printf("metric=dispatch ns=%d task=%s state=%s err=%v", time.Since(start), t.TaskID, x.State, e)
	return
}
func (n *Node) Resolve(ctx context.Context, id c.RuntimeIdentity, task string) (x c.DispatchResult, e error) {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	e = ipc.Call(ctx, n.s, n.endpoint(id), ipc.Request("TASK_RESOLVE", n.app.Name, ipc.Resolve{ID: task, Target: id}), &x)
	log.Printf("resolve=%s state=%s err=%v", task, x.State, e)
	return
}
func (n *Node) Run(ctx context.Context) error {
	if e := n.configure(); e != nil {
		return e
	}
	work, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	if e := n.transport.Start(work); e != nil {
		return e
	}
	defer n.transport.Stop(context.Background())
	drained := make(chan struct{})
	go func() { defer close(drained); n.network(ctx) }()
	if e := ipc.Serve(work, n.s, n.s.Node, n.handle); e != nil {
		return e
	}
	config.Health(ctx, n.ready.Load)
	defer func() {
		n.ready.Store(false)
		select {
		case <-drained:
		case <-time.After(time.Second):
		}
		until := time.Now().Add(5 * time.Second)
		for {
			pending := len(n.tasks) + len(n.messages) + int(n.busy.Load())
			n.life.Lock()
			for id, j := range n.life.jobs {
				if !terminal(j.state) && !(j.state == "DELEGATED" && j.task.AttemptId != "") {
					pending++
					if time.Now().After(until) {
						log.Printf("unconfirmed=%s state=%s", id, j.state)
					}
				}
			}
			n.life.Unlock()
			if pending == 0 || time.Now().After(until) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		stop()
	}()
	go n.scheduler.Reconcile(work)

	for range n.s.MaxInflightDispatch {
		go n.worker(work, n.Tasks())
		go n.worker(work, n.Messages())
	}
	for ctx.Err() == nil {
		e := n.subscribe(ctx)
		n.ready.Store(false)
		log.Printf("subscription ended: %v", e)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(200 * time.Millisecond):
		}
	}
	return nil
}
func (n *Node) subscribe(ctx context.Context) error {
	s := n.s
	a := n.app
	var h ipc.PoolHello
	if e := ipc.Call(ctx, s, s.Pool, ipc.Request("DP_HELLO", a.Name, ipc.PoolHello{SHA: a.SHA}), &h); e != nil {
		return e
	}
	l, e := ipc.Dial(ctx, s, s.Pool)
	if e != nil {
		return e
	}
	defer l.Close()
	stop := context.AfterFunc(ctx, func() { l.Close() })
	defer stop()
	l.SetDeadline(time.Now().Add(s.RPC))
	if e = l.Exchange(ipc.Request("SUBSCRIBE_EVENTS", a.Name, ipc.PoolHello{SHA: a.SHA}), &h); e != nil {
		return e
	}
	if h.SHA != a.SHA || !h.Subscribed || h.App != a.Name {
		return fmt.Errorf("APP_CONFIG_MISMATCH")
	}
	l.SetDeadline(time.Time{})
	n.ready.Store(true)
	log.Print("subscribed")
	for {
		f, e := l.ReadFrame()
		if e != nil {
			return e
		}
		start := time.Now()
		var ev ipc.EventDTO
		if f.Type != "EVENT" || f.RequestID == "" || f.AppName != a.Name || f.Decode(&ev) != nil || len(ev.Objs) != 1 {
			return errors.New("INVALID_EVENT")
		}
		gate := make(chan struct{})
		eventCtx, cancel := context.WithTimeout(ctx, s.Event)
		c.Point("T02", "category=%s key=%s", ev.Category, ev.Objs[0].ObjectKey)
		_, e = n.transport.Request(eventCtx, aapi.Address{NodeID: n.self.NodeId, ActorName: aapi.Event}, event{ev, gate})
		cancel()
		ack := ipc.EventAckDTO{Category: ev.Category, Type: ev.Type, ObjRef: ev.Objs[0], Accepted: e == nil}
		if e != nil {
			ack.Code = e.Error()
		}
		l.SetWriteDeadline(start.Add(s.Event))
		e = l.WriteFrame(f.Reply(ack, nil))
		close(gate)
		if e != nil {
			return e
		}
	}
}

func (n *Node) required() (out []ipc.Capability) {
	for _, v := range n.app.Functions {
		out = append(out, ipc.Capability{SO: v.SO, Func: v.Func})
	}
	for _, v := range n.app.Messages {
		out = append(out, ipc.Capability{SO: v.SO, Func: v.Func, Builder: true})
	}
	return
}

// A single Runtime must cover the whole application in V1.0.
func (n *Node) accepts(got []ipc.Capability) bool {
	want := n.required()
	if len(want) != len(got) {
		return false
	}
	digests := map[string]string{}
	for i, c := range got {
		sha := c.SHA
		c.SHA = ""
		if _, err := hex.DecodeString(sha); err != nil || len(sha) != 64 || c != want[i] || strings.ToLower(sha) != sha {
			return false
		}
		if old := digests[c.SO]; old != "" && old != sha {
			return false
		}
		digests[c.SO] = sha
	}
	return true
}
func (n *Node) digest(id c.RuntimeIdentity, so, fn string, builder bool) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	r := n.routes[id.RuntimeID]
	if r.id == id {
		for _, v := range r.Capabilities {
			if v.SO == so && v.Func == fn && v.Builder == builder {
				return v.SHA
			}
		}
	}
	return ""
}
