package node

import (
	"github.com/10wvw01/node-scheduler/common/app"
	"github.com/10wvw01/node-scheduler/common/config"
	"testing"
)

func TestStagingCapacity(t *testing.T) {
	for _, category := range []string{"task", "actor"} {
		ev := app.Trigger{Category: category, Type: "ready"}
		r := app.Rule{Triggers: []app.Trigger{ev}}
		a := &app.App{Objects: []app.Object{{Type: "Example", Event: ev}}, Functions: []app.Function{{Rule: r}, {Rule: r}}, Messages: []app.Message{{Rule: r}, {Rule: r}}}
		if validateStaging(config.Service{Tasks: 1, Messages: 1}, a) == nil {
			t.Fatal(category)
		}
		if err := validateStaging(config.Service{Tasks: 2, Messages: 2}, a); err != nil {
			t.Fatal(err)
		}
	}
}
