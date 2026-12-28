package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/common/ipc"
	a "github.com/10wvw01/node-scheduler/internal/actor"
	p "github.com/10wvw01/node-scheduler/internal/actor/pb"
	"github.com/10wvw01/node-scheduler/internal/actor/protoactor"
	"github.com/10wvw01/node-scheduler/internal/node/discovery"
	"github.com/10wvw01/node-scheduler/internal/node/noderesource"
	"google.golang.org/protobuf/proto"
	"log"
	"os"
	"sync"
	"time"
)

type cluster struct {
	table     *discovery.Table
	self      *p.NodeRef
	transport a.ActorTransport
	seeds     sync.Map
	life      lifecycle
}

func (n *Node) configure() error {
	file := os.Getenv("CLUSTER_CONFIG_PATH")
	if file == "" {
		return errors.New("CLUSTER_CONFIG_PATH required")
	}
	cfg, e := discovery.Load(file)
	if e != nil {
		return e
	}
	n.table = discovery.New(cfg)
	n.self = &p.NodeRef{NodeId: cfg.ID, Epoch: n.ledger.Epoch()}
	if n.transport == nil {
		n.transport = &protoactor.Transport{Self: n.self, Listen: cfg.Actor.Listen, Advertise: cfg.Actor.Addr, Lookup: n.table.Lookup}
	}
	n.life.init()
	n.prepare = n.prepareWork
	for name, h := range map[string]a.Handler{a.Event: n.event, a.Task: n.task, a.Resource: n.report, a.Discovery: n.discover} {
		if e = n.transport.Register(name, h); e != nil {
			return e
		}
	}
	if cfg.Discovery.Mode == "auto" {
		for _, addr := range cfg.Discovery.Seeds {
			n.hint(addr)
		}
	} else {
		for _, peer := range cfg.Discovery.Peers {
			n.seeds.Store(peer.Addr, true)
		}
	}
	log.Printf("node=%s epoch=%s address=%s", cfg.ID, n.self.Epoch, cfg.Actor.Addr)
	return nil
}
func (n *Node) manifest(caps []ipc.Capability) bool {
	h := sha256.New()
	for _, v := range caps {
		builder := 0
		if v.Builder {
			builder = 1
		}
		fmt.Fprintf(h, "%s\t%s\t%d\t%s\n", v.SO, v.Func, builder, v.SHA)
	}
	digest := fmt.Sprintf("%x", h.Sum(nil))
	log.Printf("manifest_digest=%s", digest)
	return n.table.Init(&p.MemberHello{Member: &p.MemberHint{Node: n.self, ActorAddress: n.table.Actor.Addr}, AppName: n.app.Name, ConfigDigest: n.app.SHA, ManifestDigest: digest})
}
func (n *Node) hint(addr string) {
	if n.table.Discovery.Mode == "auto" && addr != "" && addr != n.table.Actor.Addr {
		n.seeds.Store(addr, true)
	}
}
func (n *Node) hints() (out []*p.MemberHint) {
	for _, m := range n.table.Members(false) {
		out = append(out, m.Hello.Member)
	}
	return
}
func (n *Node) discover(_ context.Context, msg a.Message) (a.Message, error) {
	q := msg.(a.Packet)
	if q.Name == "Discovery.Register" {
		h := q.Body.(*p.MemberHello)
		if !proto.Equal(h.GetMember().GetNode(), q.From) {
			return nil, errors.New("INVALID_REQUEST")
		}
		if e := n.table.Register(h); e != nil {
			return nil, e
		}
		n.hint(h.Member.ActorAddress)
		return a.Packet{Name: "RegisterAck", Body: &p.RegisterAck{Self: n.table.Self(), Members: n.hints()}}, nil
	}
	n.table.Touch(q.From)
	for _, m := range q.Body.(*p.Sync).Members {
		n.hint(m.ActorAddress)
	}
	return a.Packet{Name: "Sync", Body: &p.Sync{Members: n.hints()}}, nil
}
func (n *Node) report(_ context.Context, msg a.Message) (a.Message, error) {
	q := msg.(a.Packet)
	r := q.Body.(*p.ResourceReport)
	if proto.Equal(r.Node, q.From) && n.table.ApplyReport(r) {
		log.Printf("report node=%s epoch=%s seq=%d available=%v", r.Node.NodeId, r.Node.Epoch, r.Sequence, r.Available)
	}
	return nil, nil
}
func (n *Node) request(ctx context.Context, to *p.NodeRef, name string, body proto.Message) (proto.Message, error) {
	timeout := time.Duration(n.table.Scheduling.Timeout) * time.Millisecond
	if name == "Task.Callback" {
		timeout = n.s.Message
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	v, e := n.transport.Request(ctx, a.Address{NodeID: to.NodeId, ActorName: a.Protocol[name].Actor}, a.Packet{Name: name, To: to, Body: body})
	if e != nil {
		return nil, e
	}
	n.table.Touch(to)
	return v.(a.Packet).Body, nil
}
func (n *Node) syncPeers(ctx context.Context) {
	self := n.table.Self()
	if self == nil {
		return
	}
	known := map[string]bool{}
	for _, m := range n.table.Members(false) {
		hint := m.Hello.Member
		known[hint.ActorAddress] = true
		v, e := n.request(ctx, hint.Node, "Discovery.Sync", &p.Sync{Members: n.hints()})
		if e == nil {
			for _, x := range v.(*p.Sync).Members {
				n.hint(x.ActorAddress)
			}
		}
	}
	for {
		more := false
		n.seeds.Range(func(k, _ any) bool {
			addr := k.(string)
			if known[addr] {
				return true
			}
			known[addr] = true
			more = true
			call, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer cancel()
			v, e := n.transport.Request(call, a.Address{NodeID: addr, ActorName: a.Discovery}, a.Packet{Name: "Discovery.Register", Body: self})
			if e != nil {
				log.Printf("register=%s err=%v", addr, e)
				return ctx.Err() == nil
			}
			ack := v.(a.Packet).Body.(*p.RegisterAck)
			if e = n.table.Register(ack.Self); e == nil {
				log.Printf("registered peer=%v", ack.Self.Member)
				for _, x := range ack.Members {
					n.hint(x.ActorAddress)
				}
			} else {
				log.Print(e)
			}
			return true
		})
		if !more || ctx.Err() != nil {
			return
		}
	}
}
func demand(b c.Budget) *p.Demand { return &p.Demand{CpuM: b.CPU, MemoryBytes: b.Memory} }
func (n *Node) broadcast(ctx context.Context, seq uint64, drain bool) {
	total, free := noderesource.Aggregate(n.ledger.Views())
	if total.CPU <= 0 || total.Memory <= 0 {
		return
	}
	if drain || !n.ready.Load() {
		free = c.Budget{}
	}
	r := &p.ResourceReport{Node: n.self, Sequence: seq, Total: demand(total), Available: demand(free)}
	for _, m := range n.table.Members(false) {
		to := m.Hello.Member.Node
		if e := n.transport.Send(ctx, a.Address{NodeID: to.NodeId, ActorName: a.Resource}, a.Packet{Name: "Resource.Report", To: to, Body: r}); e != nil {
			log.Print(e)
		}
	}
}
func (n *Node) network(ctx context.Context) {
	syncTick := time.NewTicker(time.Duration(n.table.Discovery.Sync) * time.Millisecond)
	defer syncTick.Stop()
	tick := time.NewTicker(time.Duration(n.table.Resource.Broadcast) * time.Millisecond)
	defer tick.Stop()
	var seq uint64
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-syncTick.C:
				n.syncPeers(ctx)
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			n.broadcast(context.Background(), seq+1, true)
			return
		case <-tick.C:
			seq++
			n.broadcast(ctx, seq, false)
			n.life.sweep()
		}
	}
}
