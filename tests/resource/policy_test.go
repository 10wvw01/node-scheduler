package resource_test

import (
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/internal/resource"
	"testing"
)

func TestBudget(t *testing.T) {
	d := resource.Standard()
	v := d.Available(c.Budget{CPU: 1000, Memory: 512 << 20, Queue: 32}, c.Budget{CPU: 600, Memory: 3 << 20, Queue: 31}, c.Budget{CPU: 200, Memory: 32 << 20}, c.Budget{CPU: 100, Memory: 20 << 20, Queue: 2})
	if v.CPU != 300 || v.Memory != 332<<20 || v.Queue != 0 {
		t.Fatal(v)
	}
}
