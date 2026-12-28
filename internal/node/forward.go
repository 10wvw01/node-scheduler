package node

import (
	"context"
	c "github.com/10wvw01/node-scheduler/common/contract"
	p "github.com/10wvw01/node-scheduler/internal/actor/pb"
	"github.com/10wvw01/node-scheduler/internal/node/scheduler/scoring"
	"google.golang.org/protobuf/proto"
	"log"
	"slices"
	"sort"
	"time"
)

func (n *Node) schedule(ctx context.Context, w Work) {
	t := w.remote
	n.life.Lock()
	if t.AttemptId == "" {
		if n.life.jobs[t.TaskId] != nil {
			n.life.Unlock()
			return
		}
		n.life.jobs[t.TaskId] = &flight{task: t, state: "STAGED"}
	}
	job := n.life.jobs[t.TaskId]
	if job == nil || job.state != "STAGED" {
		n.life.Unlock()
		return
	}
	job.state = "SCHEDULING"
	n.life.Unlock()
	result := n.scheduler.ScheduleLocal(ctx, w.Task)
	log.Printf("local=%s task=%s path=%v", result, t.TaskId, t.Route.VisitedNodes)
	if result == "EXHAUSTED" {
		n.scheduleRemote(ctx, t)
		return
	}
	n.observe(ctx, t)
}
func (n *Node) observe(ctx context.Context, t *p.RemoteTask) {
	check := func() bool {
		records := n.ledger.Tasks("", t.TaskId)
		if len(records) == 0 {
			return false
		}
		r := records[0]
		if r.Accepted {
			n.publish(ctx, t, "ACCEPTED", "", 1)
		}
		if r.Done() {
			log.Printf("released=%s process=%s state=%s", t.TaskId, r.Task.Target.ProcessID, r.State)
			n.publish(ctx, t, r.State, r.Reason, 2)
			return true
		}
		return false
	}
	if check() {
		return
	}
	go func() {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		warned := false
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if check() {
					return
				}
				if time.Now().UnixMilli() >= t.DeadlineUnixMs {
					if !warned {
						n.unknown(t.TaskId)
						warned = true
						tick.Reset(100 * time.Millisecond)
					}
					if time.Now().UnixMilli() >= t.DeadlineUnixMs+600000 {
						return
					}
				}
			}
		}
	}()
}
func (n *Node) unknown(id string) {
	n.life.Lock()
	defer n.life.Unlock()
	if j := n.life.jobs[id]; j != nil && !terminal(j.state) {
		j.state = "UNKNOWN"
		log.Printf("UNKNOWN task=%s next=%v attempt=%s", id, j.next, j.nextTry)
	}
}
func (n *Node) query(ctx context.Context, to *p.NodeRef, id, try string) *p.ResolveReply {
	v, e := n.request(ctx, to, "Task.Resolve", &p.Resolve{TaskId: id, AttemptId: try})
	log.Printf("resolve=%s attempt=%s node=%s err=%v", id, try, to.NodeId, e)
	if e != nil {
		return nil
	}
	r := v.(*p.ResolveReply)
	if r.Ack.GetTaskId() != id || r.Ack.AttemptId != try {
		return nil
	}
	return r
}

type candidate struct {
	node  *p.NodeRef
	score float64
}

func (n *Node) choose(t *p.RemoteTask, excluded map[string]bool) (candidate, *round) {
	var choices []candidate
	for _, m := range n.table.Members(true) {
		r := m.Report
		if excluded[r.Node.NodeId] || slices.Contains(t.Route.VisitedNodes, r.Node.NodeId) {
			continue
		}
		score, e := scoring.Unified(c.Budget{CPU: t.Resource.CpuM, Memory: t.Resource.MemoryBytes}, c.Budget{CPU: r.Available.CpuM, Memory: r.Available.MemoryBytes})
		if e != nil {
			continue
		}
		choices = append(choices, candidate{r.Node, score})
	}
	if len(choices) == 0 {
		return candidate{}, nil
	}
	sort.Slice(choices, func(i, j int) bool {
		if choices[i].score == choices[j].score {
			return choices[i].node.NodeId < choices[j].node.NodeId
		}
		return choices[i].score > choices[j].score
	})
	count := 1
	for count < len(choices) && choices[count].score == choices[0].score {
		count++
	}
	if count == 1 {
		return choices[0], nil
	}
	key := t.AppName + "\t" + t.SoName + "\t" + t.FuncName
	l := &n.life
	l.Lock()
	defer l.Unlock()
	r := l.rounds[key]
	if r == nil {
		r = &round{}
		l.rounds[key] = r
	}
	pick := choices[(r.next+r.pending)%count]
	r.pending++
	return pick, r
}
func (n *Node) scheduleRemote(ctx context.Context, t *p.RemoteTask) {
	excluded := map[string]bool{}
	for t.Route.HopCount < t.Route.MaxHops && time.Now().UnixMilli() < t.DeadlineUnixMs {
		pick, r := n.choose(t, excluded)
		to := pick.node
		if to == nil {
			break
		}
		excluded[to.NodeId] = true
		ref, _ := n.table.Lookup(to.NodeId)
		if !proto.Equal(ref, to) {
			if r != nil {
				n.life.Lock()
				r.pending--
				n.life.Unlock()
			}
			continue
		}
		req := proto.Clone(t).(*p.RemoteTask)
		req.Route.Previous = n.self
		req.AttemptId = c.ID()
		c.Point("T04", "task=%s attempt=%s node=%s score=%v", t.TaskId, req.AttemptId, to.NodeId, pick.score)
		l := &n.life
		l.Lock()
		j := l.jobs[t.TaskId]
		j.next = to
		j.nextTry = req.AttemptId
		j.state = "TRANSFERRING"
		l.Unlock()
		c.Point("T05", "task=%s attempt=%s node=%s", t.TaskId, req.AttemptId, to.NodeId)
		ack := n.transfer(ctx, to, req)
		taken := ack != nil && ack.State == "TAKEN"
		l.Lock()
		if r != nil {
			r.pending--
			if taken {
				r.next++
			}
		}
		if j.status != nil {
			l.Unlock()
			return
		}
		if taken {
			j.state = "DELEGATED"
		} else if ack != nil {
			j.next = nil
			j.nextTry = ""
		}
		l.Unlock()
		if taken {
			return
		}
		if ack == nil {
			n.unknown(t.TaskId)
			return
		}
		log.Printf("rejected=%s attempt=%s code=%s", t.TaskId, req.AttemptId, ack.Code)
		if ack.Code != "BUSY" {
			n.publish(ctx, t, "FAILED", ack.Code, 2)
			return
		}
	}
	n.publish(ctx, t, "FAILED", "NO_RESOURCE", 2)
}
func (n *Node) transfer(ctx context.Context, to *p.NodeRef, req *p.RemoteTask) *p.HandoffAck {
	ctx, cancel := context.WithDeadline(ctx, time.UnixMilli(req.DeadlineUnixMs))
	defer cancel()
	v, e := n.request(ctx, to, "Task.Handoff", req)
	var ack *p.HandoffAck
	if e == nil {
		ack = v.(*p.HandoffAck)
	}
	for {
		if ack != nil && ack.TaskId == req.TaskId && ack.AttemptId == req.AttemptId {
			if ack.State == "TAKEN" {
				c.Point("T06", "task=%s attempt=%s node=%s", req.TaskId, req.AttemptId, to.NodeId)
				return ack
			}
			if ack.State == "REJECTED" && ack.Code != "" {
				return ack
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}
		if reply := n.query(ctx, to, req.TaskId, req.AttemptId); reply != nil {
			ack = reply.Ack
		}
	}
}
