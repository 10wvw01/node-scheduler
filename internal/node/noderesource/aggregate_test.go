package noderesource

import (
	c "github.com/10wvw01/node-scheduler/common/contract"
	"testing"
)

func TestParent(t *testing.T) {
	var views []c.ProcessResourceView
	for _, id := range []string{"a", "b"} {
		v := c.ProcessResourceView{State: "READY"}
		v.Groups = []c.Group{{GroupID: id, ParentGroupID: "p", Limit: c.Budget{CPU: 1300}}, {GroupID: "p", Limit: c.Budget{CPU: 2000}, Used: c.Budget{CPU: 500}}}
		views = append(views, v)
	}
	total, free := Aggregate(views)
	if total.CPU != 2000 || free.CPU != 1500 {
		t.Fatal(total, free)
	}
	views[0].State = "STALE"
	_, free = Aggregate(views)
	if free.CPU != 1200 {
		t.Fatal(free)
	}
}
