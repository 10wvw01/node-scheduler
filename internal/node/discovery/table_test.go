package discovery

import (
	p "github.com/10wvw01/node-scheduler/internal/actor/pb"
	"testing"
	"time"
)

func TestEpoch(t *testing.T) {
	var c Config
	c.ID = "a"
	c.Discovery.Offline = 10000
	c.Resource.Expire = 3000
	c.Scheduling.CPU = .1
	d := New(c)
	now := time.Now()
	d.now = func() time.Time { return now }
	d.Init(&p.MemberHello{ManifestDigest: "sha"})
	hello := func(ep string) *p.MemberHello {
		return &p.MemberHello{ManifestDigest: "sha", Member: &p.MemberHint{Node: &p.NodeRef{NodeId: "b", Epoch: ep}, ActorAddress: "localhost:1234"}}
	}
	x, y := hello("x"), hello("y")
	bad := hello("x")
	bad.ManifestDigest = "bad"
	if d.Register(bad) == nil || d.Register(x) != nil || d.Register(y) == nil {
		t.Fatal("registration")
	}
	report := func(n *p.NodeRef, i uint64, cpu int64) bool {
		return d.ApplyReport(&p.ResourceReport{Node: n, Sequence: i, Total: &p.Demand{CpuM: 4000, MemoryBytes: 4096}, Available: &p.Demand{CpuM: cpu, MemoryBytes: 512}})
	}
	if !report(x.Member.Node, 1, 400) || len(d.Members(true)) != 0 || !report(x.Member.Node, 2, 500) || len(d.Members(true)) != 1 {
		t.Fatal("threshold")
	}
	now = now.Add(3 * time.Second)
	if report(x.Member.Node, 1, 600) || len(d.Members(true)) != 0 || len(d.Members(false)) != 1 {
		t.Fatal("expiry")
	}
	now = now.Add(7 * time.Second)
	if len(d.Members(false)) != 0 || d.Register(y) != nil || report(x.Member.Node, 10, 600) || !report(y.Member.Node, 1, 500) {
		t.Fatal("epoch")
	}
	now = now.Add(11 * time.Second)
	if d.Register(x) == nil {
		t.Fatal("retired")
	}
}

func TestStaticPeers(t *testing.T) {
	var cfg Config
	cfg.ID = "node1"
	cfg.Discovery.Mode = "static"
	cfg.Discovery.Offline = 10000
	cfg.Discovery.Peers = append(cfg.Discovery.Peers, struct {
		ID   string `json:"node_id"`
		Addr string `json:"actor_address"`
	}{"node2", "localhost:9002"})
	d := New(cfg)
	d.Init(&p.MemberHello{})
	hello := func(id string) *p.MemberHello {
		return &p.MemberHello{Member: &p.MemberHint{Node: &p.NodeRef{NodeId: id, Epoch: "epoch"}, ActorAddress: "localhost:9002"}}
	}
	if d.Register(hello("node3")) == nil || d.Register(hello("node2")) != nil {
		t.Fatal("static peer filtering")
	}
}
