package ipc_test

import (
	"encoding/json"
	c "github.com/10wvw01/node-scheduler/common/contract"
	"github.com/10wvw01/node-scheduler/common/ipc"
	m "github.com/10wvw01/node-scheduler/common/model"
	"strings"
	"testing"
)

func TestV2Wire(t *testing.T) {
	source := m.SourceContext{Node: m.NodeRef{NodeID: "n", Epoch: c.ID()}, RuntimeID: "r", ProcessID: c.ID()}
	if !source.Valid() || len(source.Node.Epoch) != 36 {
		t.Fatal(source)
	}
	f := ipc.Request("PUT_OBJECT", "app", ipc.PutObjectRequest{ObjectType: "Sample", Source: source, Data: []byte("{}")})
	b, e := json.Marshal(f)
	if e != nil || f.Version != "2.0" || strings.Count(string(b), "request_id") != 1 || strings.Count(string(b), "app_name") != 1 || !strings.Contains(string(b), "e30=") {
		t.Fatal(string(b), e)
	}
	task := c.TaskInstance{Source: source, Objs: []m.ObjRef{{Bucket: "b", ObjectKey: "k1", Type: "A"}, {Bucket: "b", ObjectKey: "k2", Type: "B"}}}
	wire := ipc.Task(task)
	back := wire.Instance()
	wire.Task.Objs[1].ObjectKey = "changed"
	if back.Source != source || back.Objs[1].ObjectKey != "k2" || task.Objs[1] != back.Objs[1] || wire.Task.Pid.ProcessID != source.ProcessID {
		t.Fatal(back)
	}
}
