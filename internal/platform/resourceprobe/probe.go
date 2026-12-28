package resourceprobe

import (
	"fmt"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/internal/platform/timing"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

type Linux struct {
	last  int64
	usage map[string]int64
}

func read(dir, name string) string { b, _ := os.ReadFile(filepath.Join(dir, name)); return string(b) }
func (p *Linux) Sample() (s c.Snapshot, err error) {
	root := "/sys/fs/cgroup"
	dir := filepath.Join(root, strings.TrimSpace(strings.TrimPrefix(read("/proc/self", "cgroup"), "0::")))
	s.At = timing.Now()
	dt := s.At - p.last
	next := map[string]int64{}
	valid := dt > 0
	for strings.HasPrefix(dir, root) {
		var st syscall.Stat_t
		if e := syscall.Stat(dir, &st); e != nil {
			return s, e
		}
		g := c.Group{GroupID: fmt.Sprint(st.Ino)}
		var q, period, u int64
		fmt.Sscan(read(dir, "cpu.max"), &q, &period)
		fmt.Sscan(read(dir, "memory.max"), &g.Limit.Memory)
		if q > 0 && period > 0 {
			g.Limit.CPU = q * 1000 / period
		}
		if dir == root && g.Limit.CPU == 0 && g.Limit.Memory == 0 {
			break
		}
		if _, e := fmt.Sscanf(read(dir, "cpu.stat"), "usage_usec %d", &u); e != nil {
			return s, e
		}
		if _, e := fmt.Sscan(read(dir, "memory.current"), &g.Used.Memory); e != nil {
			return s, e
		}
		prev, ok := p.usage[g.GroupID]
		next[g.GroupID] = u
		if !ok || u < prev || dt <= 0 {
			valid = false
		} else {
			g.Used.CPU = (u - prev) * 1000000 / dt
		}
		if n := len(s.Groups); n > 0 {
			s.Groups[n-1].ParentGroupID = g.GroupID
		} else {
			s.Used = g.Used
		}
		s.Groups = append(s.Groups, g)
		if g.Limit.CPU > 0 && (s.Limit.CPU == 0 || s.Limit.CPU > g.Limit.CPU) {
			s.Limit.CPU = g.Limit.CPU
		}
		if g.Limit.Memory > 0 && (s.Limit.Memory == 0 || s.Limit.Memory > g.Limit.Memory) {
			s.Limit.Memory = g.Limit.Memory
		}
		dir = filepath.Dir(dir)
	}
	p.last = s.At
	p.usage = next
	if !valid || s.Limit.CPU <= 0 || s.Limit.Memory <= 0 {
		return s, fmt.Errorf("quota or interval unavailable")
	}
	s.Groups[0].Limit = s.Limit
	return s, nil
}
