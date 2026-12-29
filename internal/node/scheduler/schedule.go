package scheduler

import (
	"context"
	"fmt"
	"github.com/10wvw01/node-scheduler/common/config"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/internal/platform/timing"
	"log/slog"
	"math"
	"sort"
	"sync"
	"time"
)

type TaskDispatcher interface {
	Dispatch(context.Context, c.RuntimeIdentity, c.TaskInstance) (c.DispatchResult, error)
	Resolve(context.Context, c.RuntimeIdentity, string) (c.DispatchResult, error)
}
type ScoringPolicy interface {
	Score(c.TaskInstance, []c.ProcessResourceView) ([]c.ScoredCandidate, error)
}
type ResourceManager interface {
	Outcome(string) (accepted, final bool)
	Sweep() []c.TaskInstance
	Views() []c.ProcessResourceView
	Reserve(*c.TaskInstance, c.RuntimeIdentity) bool
	Start(c.TaskInstance) bool
	Mark(string, string, string, []string)
	Update(c.DispatchResult)
}
type Scheduler struct {
	L         ResourceManager
	D         TaskDispatcher
	S         ScoringPolicy
	Limits    config.Limits
	init      sync.Once
	slots     chan struct{}
	cursors   sync.Map
	uncertain sync.Map
}

type function struct{ app, so, name string }
type cursor struct {
	gate     chan struct{}
	next     uint64
	inflight uint64
	pending  map[string]bool
}

func (s *Scheduler) setup() {
	s.init.Do(func() {
		if s.Limits == (config.Limits{}) {
			s.Limits = config.Defaults()
		}
		s.slots = make(chan struct{}, s.Limits.MaxInflightDispatch)
	})
}

// Only the function gate owner may retire an uncertain selection.
// Reports may have settled it even before the HTTP timeout.
func (s *Scheduler) settle(f *cursor) {
	for id := range f.pending {
		accepted, final := s.L.Outcome(id)
		if !final {
			continue
		}
		if accepted {
			f.next++
		}
		delete(f.pending, id)
		s.uncertain.Delete(id)
	}
}
func (s *Scheduler) dispatch(ctx context.Context, t c.TaskInstance) (c.DispatchResult, error) {
	ctx, cancel := context.WithTimeout(ctx, s.Limits.DispatchTimeout)
	defer cancel()
	return s.D.Dispatch(ctx, t.Target, t)
}
func (s *Scheduler) Schedule(ctx context.Context, t c.TaskInstance) {
	if s.ScheduleLocal(ctx, t) == "EXHAUSTED" {
		s.L.Mark(t.TaskID, "FAILED", "NO_RESOURCE", nil)
	}
}
func (s *Scheduler) ScheduleLocal(ctx context.Context, t c.TaskInstance) (result string) {
	result = "FAILED"
	if !s.L.Start(t) {
		return
	}
	id := t.TaskID
	s.L.Mark(id, "SCHEDULING", "", nil)
	s.setup()
	key := function{t.AppName, t.Definition.SO, t.FuncName}
	raw, _ := s.cursors.LoadOrStore(key, &cursor{gate: make(chan struct{}, 1), pending: map[string]bool{}})
	f := raw.(*cursor)
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	case <-ctx.Done():
		s.L.Mark(id, "FAILED", "CANCELLED", nil)
		return
	}
	select {
	case f.gate <- struct{}{}:
		defer func() { <-f.gate }()
	case <-ctx.Done():
		s.L.Mark(id, "FAILED", "CANCELLED", nil)
		return
	}
	s.settle(f)
	if ctx.Err() != nil {
		s.L.Mark(id, "FAILED", "CANCELLED", nil)
		return
	}
	views := s.L.Views()
	t.T[8] = timing.Stamp()
	var candidates []c.ProcessResourceView
	var log []string
	allowed := map[c.RuntimeIdentity]bool{}
	for _, v := range views {
		why := v.State
		n := t.Definition.Resource.Need()
		if why == "READY" {
			switch {
			case v.Platform != t.Artifact.Platform:
				why = "ABI"
			case v.Available.CPU < n.CPU:
				why = "CPU"
			case v.Available.Memory < n.Memory:
				why = "MEMORY"
			case v.Available.Queue < 1:
				why = "QUEUE"
			default:
				candidates = append(candidates, v)
				allowed[v.RuntimeIdentity] = true
			}
		}
		log = append(log, fmt.Sprint(v.ProcessID, " ", why, " ", v.Available))
	}
	t.T[9] = timing.Stamp()
	scores, e := s.S.Score(t, append([]c.ProcessResourceView(nil), candidates...))
	t.T[10] = timing.Stamp()
	bad := e != nil || len(scores) != len(candidates)
	for _, v := range scores {
		if !allowed[v.RuntimeIdentity] || math.IsNaN(v.Score) || math.IsInf(v.Score, 0) {
			bad = true
		}
		delete(allowed, v.RuntimeIdentity)
		log = append(log, fmt.Sprint(v.ProcessID, " score ", v.Score))
	}
	if bad {
		s.L.Mark(id, "FAILED", "INVALID_SCORE", log)
		return
	}
	sort.Slice(scores, func(i, j int) bool {
		if scores[i].Score == scores[j].Score {
			return scores[i].ProcessID < scores[j].ProcessID
		}
		return scores[i].Score > scores[j].Score
	})
	// Rotate only within equal-score groups, including fallback candidates.
	tied := map[string]bool{}
	for start := 0; start < len(scores); {
		end := start + 1
		for end < len(scores) && scores[end].Score == scores[start].Score {
			end++
		}
		group := scores[start:end]
		if len(group) > 1 {
			for _, v := range group {
				tied[v.ProcessID] = true
			}
			offset := int((f.next + f.inflight) % uint64(len(group)))
			copy(group, append(append([]c.ScoredCandidate{}, group[offset:]...), group[:offset]...))
		}
		start = end
	}
	s.L.Mark(id, "SCHEDULING", "", log)
	for _, v := range scores {
		window := s.Limits.AcceptDeadline
		if t.DeadlineUnixMS != 0 {
			window = min(window, time.Until(time.UnixMilli(t.DeadlineUnixMS)))
			if window <= 0 {
				s.L.Mark(id, "FAILED", "REQUEST_EXPIRED", nil)
				return
			}
		}
		t.Deadline = timing.Now() + int64(window)
		if !s.L.Reserve(&t, v.RuntimeIdentity) {
			continue
		}
		slog.Debug("dispatch", "task", id, "process", t.Target.ProcessID, "score", v.Score)
		c.Point("T07", "task=%s process=%s score=%v", id, t.Target.ProcessID, v.Score)
		if tied[v.ProcessID] {
			f.inflight++
		}
		<-f.gate
		x, err := s.dispatch(ctx, t)
		f.gate <- struct{}{}
		if tied[v.ProcessID] {
			f.inflight--
		}
		if err != nil || x.Task.TaskID != id || x.Task.Target != t.Target || !x.ValidAck() || x.Rev == 0 {
			result = "UNKNOWN"
			s.L.Mark(id, "DISPATCH_UNKNOWN", "unconfirmed", nil)
			if tied[v.ProcessID] {
				f.pending[id] = true
				s.uncertain.Store(id, f)
				s.settle(f)
			}
			return
		}
		if !x.Accepted && (x.Reason == "QUEUE_FULL" || x.Reason == "NO_RESOURCE" || x.Reason == "SCHEDULER_OVERLOADED" || x.Reason == "STALE_RESOURCE") {
			slog.Warn("dispatch rejected", "task", id, "reason", x.Reason)
			if l, ok := s.L.(interface{ Retry(c.TaskInstance) bool }); ok && l.Retry(t) {
				continue
			}
		}
		s.L.Update(x)
		if x.Accepted {
			result = "ACCEPTED"
		}
		if tied[v.ProcessID] && x.Accepted {
			f.next++
		}
		return
	}
	s.L.Mark(id, "EXHAUSTED", "", log)
	return "EXHAUSTED"
}

// Reconcile uses the same logical dispatcher for every transport. Never redispatch.
func (s *Scheduler) Reconcile(ctx context.Context) {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:

			for _, t := range s.L.Sweep() {
				if t.DeadlineUnixMS != 0 && time.Now().UnixMilli() >= t.DeadlineUnixMS {
					s.L.Mark(t.TaskID, "UNKNOWN", "RESOLVE_TIMEOUT", nil)
					slog.Warn("unconfirmed task", "task", t.TaskID)
					continue
				}
				x, e := s.D.Resolve(ctx, t.Target, t.TaskID)
				if e != nil || x.Task.TaskID != t.TaskID || x.Task.Target != t.Target || !x.ValidAck() {
					continue
				}
				if !x.Accepted {
					x.Task = t
				}
				s.L.Update(x)
			}

			s.uncertain.Range(func(_, value any) bool {
				f := value.(*cursor)
				select {
				case f.gate <- struct{}{}:
					s.settle(f)
					<-f.gate
				default:
				}
				return true
			})
		}
	}
}
