package contract

import (
	"crypto/rand"
	"fmt"

	"github.com/10wvw01/node-scheduler/common/model"
	"runtime"
)

func ID() string {
	var b [16]byte
	rand.Read(b[:])
	b[6] = b[6]&15 | 64
	b[8] = b[8]&63 | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}

type Platform struct {
	ABI   string `json:"abi_version"`
	Build string `json:"build_id"`
	Go    string `json:"go_version"`
	OS    string `json:"os"`
	Arch  string `json:"arch"`
}

func Local() Platform {
	return Platform{"task-abi-v1.0.0", "v2.1", runtime.Version(), runtime.GOOS, runtime.GOARCH}
}

type Artifact struct {
	Platform
	SHA  string `json:"sha256"`
	Size int64  `json:"size_bytes"`
}
type Demand struct {
	Cores float64 `json:"cpu_cores"`
	MB    int64   `json:"memory_mb"`
}
type FunctionDefinition struct {
	SO       string `json:"so_name"`
	Func     string `json:"func_name"`
	Resource Demand `json:"resource"`
}
type Trace struct {
	T        [19]int64 `json:"t"`
	L        [8]int64  `json:"l"`
	WorkerID int       `json:"worker_id"`
}
type RuntimeIdentity struct {
	SchedulerEpoch string `json:"scheduler_epoch"`
	ProcessID      string `json:"process_id"`
	RuntimeID      string `json:"runtime_id"`
}
type TaskInstance struct {
	TaskID         string                `json:"task_id"`
	AppName        string                `json:"app_name"`
	FuncName       string                `json:"func_name"`
	Objs           []taskapi.ObjRef      `json:"objs"`
	Source         taskapi.SourceContext `json:"source"`
	DeadlineUnixMS int64                 `json:"deadline_unix_ms"`
	Definition     FunctionDefinition    `json:"definition"`
	Artifact       Artifact              `json:"artifact"`
	Target         RuntimeIdentity       `json:"target"`
	Deadline       int64                 `json:"deadline"`
	Trace
}
type DispatchResult struct {
	Task     TaskInstance `json:"task"`
	State    string       `json:"state"`
	Reason   string       `json:"reason"`
	Rev      uint64       `json:"rev"`
	Accepted bool         `json:"accepted"`
}

func (r DispatchResult) Done() bool {
	return r.State == "FAILED" || r.State == "SUCCEEDED" || r.State == "REJECTED"
}

type Budget struct {
	CPU    int64 `json:"cpu"`
	Memory int64 `json:"memory"`
	Queue  int64 `json:"queue"`
}

func (d Demand) Need() Budget { return Budget{int64(d.Cores*1000 + 0.5), d.MB << 20, 1} }
func (b Budget) Fits(n Budget) bool {
	return b.CPU >= n.CPU && b.Memory >= n.Memory && b.Queue >= n.Queue
}

type Group struct {
	GroupID       string `json:"group_id"`
	ParentGroupID string `json:"parent_group_id"`
	Limit         Budget `json:"limit"`
	Used          Budget `json:"used"`
}
type Snapshot struct {
	Groups []Group `json:"groups"`
	RuntimeIdentity
	Platform
	Sequence uint64           `json:"sequence"`
	At       int64            `json:"at"`
	Limit    Budget           `json:"limit"`
	Used     Budget           `json:"used"`
	Workers  int              `json:"workers"`
	Busy     int              `json:"busy"`
	Active   []DispatchResult `json:"active"`
}
type ProcessResourceView struct {
	Snapshot
	State     string `json:"state"`
	Available Budget `json:"available"`
	Pending   Budget `json:"pending"`
	Committed Budget `json:"committed"`
}
type ScoredCandidate struct {
	RuntimeIdentity
	Score float64 `json:"score"`
}
