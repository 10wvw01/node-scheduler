package node_test

import (
	"github.com/10wvw01/node-scheduler/common/app"
	"github.com/10wvw01/node-scheduler/common/config"
	"github.com/10wvw01/node-scheduler/common/ipc"
	"github.com/10wvw01/node-scheduler/internal/node"
	api "github.com/10wvw01/node-scheduler/pkg/taskapi"

	m "github.com/10wvw01/node-scheduler/common/model"
	"testing"
)

type Sample struct{ Value string }

func TestStaging(t *testing.T) {
	s := config.Read()
	d := t.TempDir()
	s.Pool = d + "/pool"
	ctx := t.Context()
	rule := app.Trigger{Category: "task", Type: "run"}
	a := &app.App{Name: "app", Objects: []app.Object{{Type: "Sample", Event: rule}}}
	for _, name := range []string{"First", "Second"} {
		a.Functions = append(a.Functions, app.Function{Rule: app.Rule{Func: name, Triggers: []app.Trigger{rule, rule}}})
	}
	var e error
	ref := api.ObjRef{Bucket: "b", ObjectKey: "k", Type: "Sample"}
	s.Tasks, s.Messages = 5, 2
	n := node.NewStager(s, a)
	ev := ipc.EventDTO{AppName: "app", Source: m.SourceContext{Node: m.NodeRef{NodeID: "n", Epoch: "e"}, RuntimeID: "r", ProcessID: "source"}, Objs: []api.ObjRef{ref}, Category: "task", Type: "run"}
	for range 2 {
		if e = n.Stage(ctx, ev, nil); e != nil {
			t.Fatal(e)
		}
	}
	if len(n.Tasks()) != 4 || n.Stage(ctx, ev, nil) == nil {
		t.Fatal("staging")
	}
	ids := map[string]bool{}
	for range 4 {
		w := <-n.Tasks()
		if ids[w.Task.TaskID] || w.Task.Source != ev.Source || w.Task.Objs[0] != ref {
			t.Fatal(w)
		}
		ids[w.Task.TaskID] = true

	}
	ev.Type = "none"
	if n.Stage(ctx, ev, nil) != nil || n.Missed() != 1 {
		t.Fatal("missed")
	}
	ev.Type = "run"
	ev.Category = "actor"
	attach := false
	a.Messages = []app.Message{{Rule: app.Rule{Func: "Build", Triggers: []app.Trigger{{Category: "actor", Type: "run"}}}, Attach: &attach}}

	for _, attach = range []bool{false, true} {
		if e = n.Stage(ctx, ev, nil); e != nil {
			t.Fatal(e)
		}
		w := <-n.Messages()
		if len(w.Message.Objs) != 1 || w.Message.MessageID == "" || w.Message.Attach != attach || w.Message.Func != "Build" {
			t.Fatal(w)
		}

	}
}
func TestNodeWithoutSO(t *testing.T) {
	s := config.Read()
	s.App = "../../config/app.json"
	s.SO = t.TempDir()
	if _, e := node.New(s); e != nil {
		t.Fatal(e)
	}
}
