package taskapi

type ObjRef struct {
	Bucket    string `json:"bucket"`
	ObjectKey string `json:"object_key"`
	Type      string `json:"type"`
}
type PID struct {
	ProcessID string `json:"process_id"`
}
type Event struct {
	AppName  string    `json:"app_name"`
	Category string    `json:"category"`
	Type     string    `json:"type"`
	Objs     []*ObjRef `json:"objs"`
	Pid      *PID      `json:"pid"`
}
type Task struct {
	SoName   string    `json:"so_name"`
	FuncName string    `json:"func_name"`
	Objs     []*ObjRef `json:"objs"`
	Pid      *PID      `json:"pid"`
}
type Message struct {
	Msg  any       `json:"msg"`
	Objs []*ObjRef `json:"objs"`
	Pid  *PID      `json:"pid"`
}

type NodeRef struct {
	NodeID string `json:"node_id"`
	Epoch  string `json:"epoch"`
}
type SourceContext struct {
	Node      NodeRef `json:"node"`
	RuntimeID string  `json:"runtime_id"`
	ProcessID string  `json:"process_id"`
}

func (s SourceContext) Valid() bool {
	return s.Node.NodeID != "" && s.Node.Epoch != "" && s.RuntimeID != "" && s.ProcessID != ""
}
func (r ObjRef) Valid() bool { return r.Bucket != "" && r.ObjectKey != "" && r.Type != "" }
