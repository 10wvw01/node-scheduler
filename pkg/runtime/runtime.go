package runtime

import (
	"context"
	"github.com/10wvw01/node-scheduler/common/config"
	rt "github.com/10wvw01/node-scheduler/internal/runtime"
	api "github.com/10wvw01/node-scheduler/pkg/taskapi"
	"time"
)

type Actor interface {
	Bind(*api.DataSDK) api.Actor
	Completed(api.Message, time.Time)
	Run(context.Context, func() *api.DataSDK)
}

func Run(ctx context.Context, actor Actor) error {
	r := &rt.Runtime{S: config.Read()}

	r.Adapter.After = actor.Completed
	r.Adapter.Handler = func(pid string) api.Actor { return actor.Bind(r.SDK(ctx, pid)) }
	return r.Run(ctx, func(ctx context.Context, r *rt.Runtime) {
		actor.Run(ctx, func() *api.DataSDK {
			if !r.Manager.Ready() {
				return nil
			}
			return r.SDK(ctx, r.Manager.Identity().ProcessID)
		})
	})
}
