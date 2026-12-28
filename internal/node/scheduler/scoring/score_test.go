package scoring

import (
	c "github.com/10wvw01/node-scheduler/common/contract"
	"testing"
)

func TestNegative(t *testing.T) {
	for _, x := range []struct {
		cpu, mem int64
		want     float64
	}{{500, 512, -1}, {2000, 2048, .5}, {500, 2048, -.25}} {
		got, e := Unified(c.Budget{CPU: 1000, Memory: 1024}, c.Budget{CPU: x.cpu, Memory: x.mem})
		if e != nil || got != x.want {
			t.Fatal(got, e)
		}
	}
}
