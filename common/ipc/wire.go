package ipc

import (
	"encoding/json"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/common/model"
)

type IPCEnvelope struct {
	Version   string          `json:"version"`
	RequestID string          `json:"request_id,omitempty"`
	Type      string          `json:"type"`
	AppName   string          `json:"app_name,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Error     *IPCError       `json:"error,omitempty"`
}
type IPCError struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
}
type PutObjectRequest struct {
	ObjectType string                `json:"object_type"`
	Source     taskapi.SourceContext `json:"source"`
	Data       []byte                `json:"data"`
}
type PutObjectResponse struct {
	ObjRef    *taskapi.ObjRef `json:"obj_ref,omitempty"`
	Committed bool            `json:"committed"`
	Notified  bool            `json:"notified"`
}
type GetObjectRequest struct {
	ObjRef taskapi.ObjRef `json:"obj_ref"`
}
type GetObjectResponse struct {
	ObjectType string `json:"object_type"`
	Data       []byte `json:"data"`
}
type EventDTO struct {
	AppName  string                `json:"app_name"`
	Category string                `json:"category"`
	Type     string                `json:"type"`
	Objs     []taskapi.ObjRef      `json:"objs"`
	Source   taskapi.SourceContext `json:"source"`
}
type TaskEnvelope struct {
	Source      taskapi.SourceContext `json:"source"`
	TaskID      string                `json:"task_id"`
	AppName     string                `json:"app_name"`
	Task        taskapi.Task          `json:"task"`
	Target      c.RuntimeIdentity     `json:"target"`
	DeadlineNS  int64                 `json:"deadline_ns"`
	ArtifactSHA string                `json:"artifact_sha256"`
	Resource    c.Demand              `json:"resource"`
	Revision    uint64                `json:"revision"`
}
type Capability struct {
	SO      string `json:"so_name"`
	Func    string `json:"func_name"`
	Builder bool   `json:"builder"`
	SHA     string `json:"sha256,omitempty"`
}
type MessageWire struct {
	Capability
	Category  string `json:"category"`
	Type      string `json:"type"`
	Attach    bool   `json:"attach_objs"`
	MessageID string `json:"message_id"`
	AppName   string `json:"app_name"`

	Objs   []taskapi.ObjRef      `json:"objs"`
	Source taskapi.SourceContext `json:"source"`
}
type EventAckDTO struct {
	Category string         `json:"category"`
	Type     string         `json:"type"`
	Accepted bool           `json:"accepted"`
	Code     string         `json:"code"`
	ObjRef   taskapi.ObjRef `json:"obj_ref"`
}
type Hello struct {
	NodeID   string       `json:"node_id"`
	Required []Capability `json:"required,omitempty"`
	SHA      string       `json:"config_sha256"`
	Epoch    string       `json:"epoch"`
	App      string       `json:"app_name"`
	Ready    bool         `json:"ready"`
}
type PoolHello struct {
	App        string `json:"app_name"`
	SHA        string `json:"config_digest"`
	Ready      bool   `json:"storage_ready"`
	Subscribed bool   `json:"subscribed"`
}
type Registration struct {
	Capabilities []Capability `json:"capabilities"`
	ID           string       `json:"runtime_id"`
	Endpoint     string       `json:"endpoint"`
	Platform     c.Platform   `json:"platform"`
	Workers      int          `json:"workers"`
	Capacity     int          `json:"queue_size"`
	Instance     string       `json:"instance"`
}
type Registered struct {
	c.RuntimeIdentity
	Interval int64 `json:"report_interval_ns"`
}
type Retire struct {
	c.RuntimeIdentity
	Exit bool `json:"unregister"`
}
type Resolve struct {
	ID     string            `json:"task_id"`
	Target c.RuntimeIdentity `json:"target"`
}
type MessageAck struct {
	ID     string `json:"message_id"`
	OK     bool   `json:"success"`
	Reason string `json:"reason"`
}

func Task(t c.TaskInstance) TaskEnvelope {
	refs := make([]*taskapi.ObjRef, len(t.Objs))
	for i, r := range t.Objs {
		refs[i] = &r
	}
	return TaskEnvelope{t.Source, t.TaskID, t.AppName, taskapi.Task{SoName: t.Definition.SO, FuncName: t.FuncName, Objs: refs, Pid: &taskapi.PID{ProcessID: t.Source.ProcessID}}, t.Target, t.Deadline, t.Artifact.SHA, t.Definition.Resource, 1}
}
func (t TaskEnvelope) Instance() c.TaskInstance {
	refs := make([]taskapi.ObjRef, len(t.Task.Objs))
	for i, r := range t.Task.Objs {
		if r != nil {
			refs[i] = *r
		}
	}
	return c.TaskInstance{TaskID: t.TaskID, AppName: t.AppName, FuncName: t.Task.FuncName, Objs: refs, Source: t.Source, Target: t.Target, Deadline: t.DeadlineNS, Definition: c.FunctionDefinition{SO: t.Task.SoName, Func: t.Task.FuncName, Resource: t.Resource}, Artifact: c.Artifact{Platform: c.Local(), SHA: t.ArtifactSHA}}
}
