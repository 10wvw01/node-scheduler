package noderesource

import (
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/internal/resource"
)

type group struct {
	c.Group
	at                 int64
	pending, committed c.Budget
	ready, leaf        bool
	children           []*group
}

func capBy(b, l c.Budget) c.Budget {
	if l.CPU > 0 {
		b.CPU = min(b.CPU, l.CPU)
	}
	if l.Memory > 0 {
		b.Memory = min(b.Memory, l.Memory)
	}
	return b
}
func (g *group) sum() (total, free c.Budget) {
	for _, child := range g.children {
		t, f := child.sum()
		resource.Add(&total, t)
		resource.Add(&free, f)
	}
	if g.leaf {
		total = g.Limit
		free = total
	}
	total = capBy(total, g.Limit)
	if !g.ready {
		return total, c.Budget{}
	}
	available := resource.Standard().Available(g.Limit, g.Used, g.committed, g.pending)
	if g.Limit.CPU > 0 {
		free.CPU = min(free.CPU, available.CPU)
	}
	if g.Limit.Memory > 0 {
		free.Memory = min(free.Memory, available.Memory)
	}
	return total, free
}

// Groups run from leaf to root. A shared quota uses the latest measurement once.
func Aggregate(views []c.ProcessResourceView) (total, free c.Budget) {
	groups := map[string]*group{}
	for _, v := range views {
		for i, x := range v.Groups {
			g := groups[x.GroupID]
			if g == nil {
				g = &group{Group: x}
				groups[x.GroupID] = g
			}
			if v.At >= g.at {
				g.Group = x
				g.at = v.At
			}
			g.leaf = g.leaf || i == 0
			g.ready = g.ready || v.State == "READY"
			resource.Add(&g.pending, v.Pending)
			resource.Add(&g.committed, v.Committed)
		}
	}
	root := group{ready: true}
	for _, g := range groups {
		parent := groups[g.ParentGroupID]
		if g.ParentGroupID == "" {
			parent = &root
		}
		if parent != nil {
			parent.children = append(parent.children, g)
		}
	}
	return root.sum()
}
