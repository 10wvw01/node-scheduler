package discovery

import (
	"encoding/json"
	"errors"
	p "github.com/10wvw01/node-scheduler/internal/actor/pb"
	"google.golang.org/protobuf/proto"
	"net"
	"os"
	"strconv"
	"sync"
	"time"
)

type Config struct {
	ID    string `json:"node_id"`
	Actor struct {
		Provider string `json:"provider"`
		Listen   string `json:"listen"`
		Addr     string `json:"advertise_addr"`
	} `json:"actor"`
	Discovery struct {
		Mode  string   `json:"mode"`
		Seeds []string `json:"seed_nodes"`
		Peers []struct {
			ID   string `json:"node_id"`
			Addr string `json:"actor_address"`
		} `json:"peers"`
		Sync    int `json:"sync_interval_ms"`
		Offline int `json:"offline_timeout_ms"`
	} `json:"discovery"`
	Resource struct {
		Broadcast int `json:"broadcast_interval_ms"`
		Expire    int `json:"expire_timeout_ms"`
	} `json:"resource"`
	Scheduling struct {
		CPU     float64 `json:"cpu_threshold"`
		Memory  float64 `json:"memory_threshold"`
		Hops    uint32  `json:"max_hops"`
		Timeout int     `json:"remote_dispatch_timeout_ms"`
	} `json:"scheduling"`
}

func address(s string, listen bool) bool {
	host, port, e := net.SplitHostPort(s)
	n, err := strconv.Atoi(port)
	return e == nil && err == nil && n > 0 && n <= 65535 && host != "" && (listen || !net.ParseIP(host).IsUnspecified() && host != "*")
}
func Load(file string) (Config, error) {
	var c Config
	c.Discovery.Sync = 5000
	c.Discovery.Offline = 10000
	c.Resource.Broadcast = 1000
	c.Resource.Expire = 3000
	c.Scheduling.CPU = .1
	c.Scheduling.Memory = .1
	c.Scheduling.Timeout = 500
	b, e := os.ReadFile(file)
	if e != nil {
		return c, e
	}
	if e = json.Unmarshal(b, &c); e != nil {
		return c, e
	}
	a, d, r, s := c.Actor, c.Discovery, c.Resource, c.Scheduling
	bad := errors.New("INVALID_CLUSTER_CONFIG")
	if c.ID == "" || a.Provider != "protoactor" || !address(a.Listen, true) || !address(a.Addr, false) || d.Sync <= 0 || r.Broadcast <= 0 || r.Broadcast >= r.Expire || r.Expire >= d.Offline || s.Timeout <= 0 || s.CPU < 0 || s.CPU >= 1 || s.Memory < 0 || s.Memory >= 1 {
		return c, bad
	}
	if d.Mode == "auto" && len(d.Seeds) > 0 {
		for _, x := range d.Seeds {
			if !address(x, false) {
				return c, bad
			}
		}
	} else if d.Mode == "static" && d.Peers != nil {
		ids, addrs := map[string]bool{c.ID: true}, map[string]bool{a.Addr: true}
		for _, x := range d.Peers {
			if ids[x.ID] || x.ID == "" || addrs[x.Addr] || !address(x.Addr, false) {
				return c, bad
			}
			ids[x.ID] = true
			addrs[x.Addr] = true
		}
	} else {
		return c, bad
	}
	return c, nil
}

type NodeMember struct {
	Hello                *p.MemberHello
	LastSeen, LastUpdate time.Time
	Report               *p.ResourceReport
}
type Table struct {
	Config
	mu      sync.Mutex
	self    *p.MemberHello
	members map[string]NodeMember
	retired map[[2]string]bool
	now     func() time.Time
}

func New(c Config) *Table {
	return &Table{Config: c, members: map[string]NodeMember{}, retired: map[[2]string]bool{}, now: time.Now}
}
func (t *Table) Init(h *p.MemberHello) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.self == nil {
		t.self = h
	}
	return proto.Equal(t.self, h)
}
func (t *Table) Self() *p.MemberHello { t.mu.Lock(); defer t.mu.Unlock(); return t.self }
func (t *Table) online(m NodeMember) bool {
	return m.Hello != nil && t.now().Sub(m.LastSeen) < time.Duration(t.Discovery.Offline)*time.Millisecond
}
func (t *Table) Register(h *p.MemberHello) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := h.GetMember().GetNode()
	addr := h.GetMember().GetActorAddress()
	if t.self == nil || n.GetNodeId() == "" || n.Epoch == "" || !address(addr, false) || h.AppName != t.self.AppName || h.ConfigDigest != t.self.ConfigDigest || h.ManifestDigest != t.self.ManifestDigest {
		return errors.New("INCOMPATIBLE")
	}
	if t.Discovery.Mode == "static" {
		ok := false
		for _, x := range t.Discovery.Peers {
			if x.Addr == addr && x.ID == n.NodeId {
				ok = true
			}
		}
		if !ok {
			return errors.New("UNREGISTERED")
		}
	}
	conflict := errors.New("NODE_CONFLICT")
	if n.NodeId == t.ID || addr == t.Actor.Addr || t.retired[[2]string{n.NodeId, n.Epoch}] {
		return conflict
	}
	for id, m := range t.members {
		if id != n.NodeId && m.Hello.Member.ActorAddress == addr && t.online(m) {
			return conflict
		}
	}
	m := t.members[n.NodeId]
	if m.Hello != nil && !proto.Equal(m.Hello, h) {
		old := m.Hello.Member.Node
		if t.online(m) || old.Epoch == n.Epoch {
			return conflict
		}
		t.retired[[2]string{old.NodeId, old.Epoch}] = true
		m = NodeMember{}
	}
	m.Hello = h
	m.LastSeen = t.now()
	t.members[n.NodeId] = m
	return nil
}
func (t *Table) Lookup(id string) (*p.NodeRef, string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.members[id]
	if !t.online(m) {
		return nil, ""
	}
	return m.Hello.Member.Node, m.Hello.Member.ActorAddress
}
func (t *Table) Touch(n *p.NodeRef) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.members[n.NodeId]
	if !t.online(m) || !proto.Equal(n, m.Hello.Member.Node) {
		return false
	}
	m.LastSeen = t.now()
	t.members[n.NodeId] = m
	return true
}
func (t *Table) ApplyReport(r *p.ResourceReport) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.members[r.GetNode().GetNodeId()]
	if !t.online(m) || !proto.Equal(m.Hello.Member.Node, r.Node) || r.Sequence <= m.Report.GetSequence() || r.Total.GetCpuM() <= 0 || r.Total.MemoryBytes <= 0 || r.Available == nil || r.Available.CpuM < 0 || r.Available.CpuM > r.Total.CpuM || r.Available.MemoryBytes < 0 || r.Available.MemoryBytes > r.Total.MemoryBytes {
		return false
	}
	m.Report = r
	m.LastUpdate = t.now()
	m.LastSeen = m.LastUpdate
	t.members[r.Node.NodeId] = m
	return true
}
func (t *Table) Members(eligible bool) (out []NodeMember) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range t.members {
		if !t.online(m) {
			continue
		}
		if eligible {
			r := m.Report
			if r == nil || t.now().Sub(m.LastUpdate) >= time.Duration(t.Resource.Expire)*time.Millisecond || float64(r.Available.CpuM)/float64(r.Total.CpuM) <= t.Scheduling.CPU || float64(r.Available.MemoryBytes)/float64(r.Total.MemoryBytes) <= t.Scheduling.Memory {
				continue
			}
		}
		out = append(out, m)
	}
	return
}
