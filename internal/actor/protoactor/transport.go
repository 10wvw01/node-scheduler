package protoactor

import (
	"context"
	"errors"
	"fmt"
	c "github.com/10wvw01/node-scheduler/common/contract"
	a "github.com/10wvw01/node-scheduler/internal/actor"
	"github.com/10wvw01/node-scheduler/internal/actor/pb"
	"github.com/asynkron/protoactor-go/actor"
	"github.com/asynkron/protoactor-go/remote"
	"google.golang.org/protobuf/proto"
	"net"
	"reflect"
	"strconv"
	"sync"
	"time"
)

type key struct{ node, epoch, name string }
type requestKey struct{ node, epoch, id string }
type Transport struct {
	requests          map[requestKey]time.Time
	nextSweep         time.Time
	Self              *pb.NodeRef
	Listen, Advertise string
	Lookup            func(string) (*pb.NodeRef, string)
	handlers          map[string]a.Handler
	sys               *actor.ActorSystem
	remote            *remote.Remote
	mu                sync.Mutex
	cache             map[key]*actor.PID
}

var _ a.ActorTransport = (*Transport)(nil)

func (t *Transport) Register(name string, h a.Handler) error {
	if t.handlers == nil {
		t.handlers = map[string]a.Handler{}
	}
	if t.handlers[name] != nil {
		return errors.New("DUPLICATE_ACTOR")
	}
	if t.sys != nil || h == nil {
		return errors.New("INVALID_ACTOR")
	}
	t.handlers[name] = h
	return nil
}
func (t *Transport) Start(ctx context.Context) (err error) {
	host, p, e := net.SplitHostPort(t.Listen)
	if e != nil {
		return e
	}
	port, e := strconv.Atoi(p)
	if e != nil {
		return e
	}
	for _, name := range []string{a.Event, a.Task, a.Resource, a.Discovery} {
		if t.handlers[name] == nil {
			return errors.New("missing actor " + name)
		}
	}
	t.sys = actor.NewActorSystem()
	t.cache = map[key]*actor.PID{}
	t.requests = map[requestKey]time.Time{}
	t.remote = remote.NewRemote(t.sys, remote.Configure(host, port, remote.WithAdvertisedHost(t.Advertise)))
	defer func() {
		if v := recover(); v != nil {
			t.sys.Shutdown()
			err = fmt.Errorf("remote start: %v", v)
		}
	}()
	t.remote.Start()
	// One physical actor per scheduler; logical handlers remain separate modules.
	_, e = t.sys.Root.SpawnNamed(actor.PropsFromFunc(func(ac actor.Context) {
		from := ac.Sender()
		switch msg := ac.Message().(type) {
		case local:
			if msg.ctx.Err() != nil {
				ac.Respond(result{nil, msg.ctx.Err()})
				return
			}
			v, err := t.handlers[a.Event](msg.ctx, msg.Message)
			ac.Respond(result{v, err})
		case *pb.Envelope:
			// The protobuf kind identifies the logical handler, not a remote PID.
			var name string
			switch a.Protocol[msg.Kind].Actor {
			case a.Task:
				name = a.Task
			case a.Resource:
				name = a.Resource
			case a.Discovery:
				name = a.Discovery
			default:
				return
			}
			run := func() {
				reply := t.handle(ctx, name, t.handlers[name], msg)
				if from != nil && reply != nil {
					faultReply(reply.Kind, func() { t.sys.Root.Send(from, reply) })
				}
			}
			// Preserve the asynchronous I/O paths to avoid blocking the shared mailbox.
			switch msg.Kind {
			case "Task.Accepted", "Task.Completed", "Task.Callback":
				go run()
			default:
				run()
			}
		}
	}), schedulerActorName)
	if e != nil {
		t.Stop(ctx)
		return e
	}
	return nil
}

const schedulerActorName = "scheduler-actor"

type local struct {
	a.Message
	ctx context.Context
}
type result struct {
	msg a.Message
	err error
}

func (t *Transport) handle(ctx context.Context, name string, h a.Handler, in *pb.Envelope) (out *pb.Envelope) {
	spec := a.Protocol[in.Kind]
	out = &pb.Envelope{Version: "2.0", Sender: t.Self, TargetId: in.Sender.GetNodeId(), TargetEpoch: in.Sender.GetEpoch(), RequestId: in.RequestId, Kind: spec.Reply}
	fail := func(code string) *pb.Envelope { out.Code = code; out.Detail = code; return out }
	defer func() {
		if recover() != nil {
			out = fail("HANDLER_ERROR")
		}
	}()
	if spec.Actor != name || in.Version != "2.0" || in.RequestId == "" || in.Sender.GetNodeId() == "" || in.Sender.GetEpoch() == "" || in.Code != "" {
		return fail("INVALID_REQUEST")
	}
	if in.Kind != "Discovery.Register" || in.TargetId != "" {
		if in.TargetId != t.Self.NodeId || in.TargetEpoch != t.Self.Epoch {
			return fail("STALE_TARGET")
		}
	}
	if in.Kind != "Discovery.Register" {
		node, _ := t.Lookup(in.Sender.NodeId)
		if !proto.Equal(node, in.Sender) {
			return fail("UNREGISTERED")
		}
	}
	if spec.Response != nil && !t.claim(in) {
		return fail("INVALID_REQUEST")
	}
	body, e := a.Decode(in.Payload, spec.Request)
	if e != nil {
		return fail(e.Error())
	}
	v, e := h(ctx, a.Packet{Name: in.Kind, From: in.Sender, To: t.Self, Body: body})
	if e != nil {
		return fail(e.Error())
	}
	if spec.Response == nil {
		return nil
	}
	p := v.(a.Packet)
	if p.Name != spec.Reply || reflect.TypeOf(p.Body) != reflect.TypeOf(spec.Response) {
		return fail("INVALID_RESPONSE")
	}
	out.Payload, e = proto.Marshal(p.Body)
	if e != nil {
		return fail("INVALID_RESPONSE")
	}
	return out
}
func (t *Transport) pid(ref *pb.NodeRef, addr, name string) *actor.PID {
	if ref == nil {
		return actor.NewPID(addr, name)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	k := key{ref.NodeId, ref.Epoch, name}
	for old := range t.cache {
		if old.node == k.node && old.epoch != k.epoch {
			delete(t.cache, old)
		}
	}
	if p := t.cache[k]; p != nil && p.Address == addr {
		return p
	}
	p := actor.NewPID(addr, name)
	t.cache[k] = p
	return p
}
func (t *Transport) Send(ctx context.Context, d a.Address, m a.Message) error {
	_, e := t.call(ctx, d, m, false)
	return e
}
func (t *Transport) Request(ctx context.Context, d a.Address, m a.Message) (a.Message, error) {
	return t.call(ctx, d, m, true)
}
func (t *Transport) call(ctx context.Context, d a.Address, m a.Message, wait bool) (a.Message, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	timeout := 500 * time.Millisecond
	if end, ok := ctx.Deadline(); ok {
		timeout = time.Until(end)
	}
	if d.ActorName == a.Event {
		if d.NodeID != t.Self.NodeId || !wait {
			return nil, errors.New("LOCAL_ONLY")
		}
		v, e := t.sys.Root.RequestFuture(actor.NewPID(t.sys.Address(), schedulerActorName), local{m, ctx}, timeout).Result()
		if e != nil {
			return nil, e
		}
		r := v.(result)
		return r.msg, r.err
	}
	p, ok := m.(a.Packet)
	spec := a.Protocol[m.Kind()]
	if !ok || spec.Actor != d.ActorName || wait != (spec.Response != nil) || reflect.TypeOf(p.Body) != reflect.TypeOf(spec.Request) {
		return nil, errors.New("INVALID_REQUEST")
	}
	var to *pb.NodeRef
	addr := d.NodeID
	if p.Name != "Discovery.Register" {
		to, addr = t.Lookup(d.NodeID)
		if to == nil || !proto.Equal(to, p.To) {
			return nil, errors.New("STALE_TARGET")
		}
	}
	b, e := proto.Marshal(p.Body)
	if e != nil {
		return nil, e
	}
	env := &pb.Envelope{Version: "2.0", Kind: p.Name, RequestId: c.ID(), Sender: t.Self, TargetId: to.GetNodeId(), TargetEpoch: to.GetEpoch(), Payload: b}
	pid := t.pid(to, addr, schedulerActorName)
	if !wait {
		t.sys.Root.Send(pid, env)
		return nil, nil
	}
	v, e := t.sys.Root.RequestFuture(pid, env, timeout).Result()
	if e != nil {
		return nil, e
	}
	r, ok := v.(*pb.Envelope)
	if !ok || r.Version != "2.0" || r.RequestId != env.RequestId || r.Kind != spec.Reply || r.TargetId != t.Self.NodeId || r.TargetEpoch != t.Self.Epoch || r.Sender.GetNodeId() == "" || r.Sender.GetEpoch() == "" || to != nil && !proto.Equal(r.Sender, to) {
		return nil, errors.New("INVALID_RESPONSE")
	}
	if r.Code != "" {
		return nil, errors.New(r.Code)
	}
	body, e := a.Decode(r.Payload, spec.Response)
	if e != nil {
		return nil, e
	}
	if ack, ok := body.(*pb.RegisterAck); ok && (!proto.Equal(ack.Self.GetMember().GetNode(), r.Sender) || ack.Self.Member.ActorAddress != addr) {
		return nil, errors.New("INVALID_RESPONSE")
	}
	switch x := p.Body.(type) {
	case *pb.Resolve:
		ack := body.(*pb.ResolveReply).Ack
		if ack == nil || ack.TaskId != x.TaskId || ack.AttemptId != x.AttemptId {
			return nil, errors.New("INVALID_RESPONSE")
		}
	case *pb.RemoteTask:
		ack := body.(*pb.HandoffAck)
		if ack.TaskId != x.TaskId || ack.AttemptId != x.AttemptId {
			return nil, errors.New("INVALID_RESPONSE")
		}
	case *pb.TaskStatus:
		ack := body.(*pb.StatusAck)
		if ack.TaskId != x.TaskId || ack.Revision != x.Revision {
			return nil, errors.New("INVALID_RESPONSE")
		}
	case *pb.Callback:
		if body.(*pb.MessageAck).MessageId != x.MessageId {
			return nil, errors.New("INVALID_RESPONSE")
		}
	}
	return a.Packet{Name: r.Kind, From: r.Sender, To: t.Self, Body: body}, nil
}
func (t *Transport) Stop(context.Context) error {
	t.remote.Shutdown(false)
	t.sys.Shutdown()
	return nil
}

// Network request IDs are single-use. Logical retries keep the attempt or
// message ID, but always carry a new request ID.
func (t *Transport) claim(in *pb.Envelope) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	if now.After(t.nextSweep) {
		for k, until := range t.requests {
			if now.After(until) {
				delete(t.requests, k)
			}
		}
		t.nextSweep = now.Add(time.Minute)
	}
	k := requestKey{in.Sender.NodeId, in.Sender.Epoch, in.RequestId}
	if now.Before(t.requests[k]) {
		return false
	}
	t.requests[k] = now.Add(10 * time.Minute)
	return true
}
