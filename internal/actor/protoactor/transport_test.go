package protoactor

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	a "github.com/10wvw01/node-scheduler/internal/actor"
	p "github.com/10wvw01/node-scheduler/internal/actor/pb"
	"github.com/asynkron/protoactor-go/actor"
	"google.golang.org/protobuf/proto"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestCodecPID(t *testing.T) {
	tr := Transport{cache: map[key]*actor.PID{}}
	old := &p.NodeRef{NodeId: "a", Epoch: "old"}
	next := &p.NodeRef{NodeId: "a", Epoch: "next"}
	one := tr.pid(old, "host:1", schedulerActorName)
	if one != tr.pid(old, "host:1", schedulerActorName) || one == tr.pid(next, "host:1", schedulerActorName) || len(tr.cache) != 1 {
		t.Fatal("PID invalidation")
	}
	msg := &p.ResolveReply{Ack: &p.HandoffAck{TaskId: "t", AttemptId: "1", State: "TAKEN"}, Next: next, NextAttemptId: "2"}
	data, e := proto.Marshal(msg)
	if e != nil {
		t.Fatal(e)
	}
	v, e := a.Decode(data, &p.ResolveReply{})
	if e != nil || !proto.Equal(msg, v) {
		t.Fatal(v, e)
	}
	if _, e = a.Decode([]byte{0xff}, &p.ResolveReply{}); e == nil {
		t.Fatal("malformed")
	}
}
func TestRemote(t *testing.T) {
	ctx := t.Context()
	peer := func(id string) *Transport {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		addr := l.Addr().String()
		l.Close()
		return &Transport{Listen: addr, Advertise: addr, Self: &p.NodeRef{NodeId: id, Epoch: "epoch" + id}}
	}
	x, y := peer("a"), peer("b")
	// Remote.Start sets a process-global gRPC logger. Run one scheduler per OS process.
	tr := x
	child := os.Getenv("YUNHE_TEST_PEER") != ""
	if child {
		x.Listen = os.Getenv("YUNHE_TEST_ORIGIN")
		y.Listen = os.Getenv("YUNHE_TEST_PEER")
		y.Advertise = y.Listen
		tr = y
	} else {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRemote$")
		cmd.Env = append(os.Environ(), "YUNHE_TEST_PEER="+y.Listen, "YUNHE_TEST_ORIGIN="+x.Listen)
		cmd.Stderr = os.Stderr
		in, _ := cmd.StdinPipe()
		out, _ := cmd.StdoutPipe()
		if e := cmd.Start(); e != nil {
			t.Fatal(e)
		}
		defer func() {
			in.Close()
			if e := cmd.Wait(); e != nil {
				t.Error(e)
			}
		}()
		scan := bufio.NewScanner(out)
		for scan.Scan() {
			if scan.Text() == "READY" {
				break
			}
		}
		if scan.Text() != "READY" {
			t.Fatal("child failed")
		}
	}
	{
		tr.Lookup = func(id string) (*p.NodeRef, string) {
			if id == "a" {
				return x.Self, x.Listen
			}
			return y.Self, y.Listen
		}
		h := func(ctx context.Context, m a.Message) (a.Message, error) {
			if m.Kind() == "EVENT" {
				return m, nil
			}
			if m.Kind() == "Discovery.Sync" {
				return a.Packet{Name: "Sync", Body: &p.Sync{}}, nil
			}
			if m.Kind() == "Resource.Report" {
				return nil, nil
			}
			q := m.(a.Packet).Body.(*p.Resolve)
			switch q.TaskId {
			case "panic":
				panic("handler")
			case "slow":
				time.Sleep(60 * time.Millisecond)
			case "bad":
				q.AttemptId = "wrong"
			}
			return a.Packet{Name: "ResolveReply", Body: &p.ResolveReply{Ack: &p.HandoffAck{TaskId: q.TaskId, AttemptId: q.AttemptId, State: "TAKEN"}}}, nil
		}
		for _, name := range []string{a.Event, a.Discovery, a.Task, a.Resource} {
			if e := tr.Register(name, h); e != nil {
				t.Fatal(e)
			}
		}
		if tr.Register(a.Task, h) == nil {
			t.Fatal("duplicate")
		}
		if e := tr.Start(ctx); e != nil {
			t.Fatal(e)
		}
		defer tr.Stop(ctx)
		if child {
			fmt.Println("READY")
			os.Stdin.Read(make([]byte, 1))
			return
		}
	}
	if _, e := x.Request(ctx, a.Address{NodeID: "b", ActorName: a.Event}, a.Packet{Name: "EVENT"}); e == nil {
		t.Fatal("remote event")
	}
	if _, e := x.Request(ctx, a.Address{NodeID: "a", ActorName: a.Event}, a.Packet{Name: "EVENT"}); e != nil {
		t.Fatal("local event", e)
	}
	discoverCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	if _, e := x.Request(discoverCtx, a.Address{NodeID: "b", ActorName: a.Discovery}, a.Packet{Name: "Discovery.Sync", To: y.Self, Body: &p.Sync{}}); e != nil {
		cancel()
		t.Fatal("discovery", e)
	}
	cancel()
	request := func(id string, d time.Duration) error {
		ctx, cancel := context.WithTimeout(ctx, d)
		defer cancel()
		_, e := x.Request(ctx, a.Address{NodeID: "b", ActorName: a.Task}, a.Packet{Name: "Task.Resolve", To: y.Self, Body: &p.Resolve{TaskId: id, AttemptId: "id"}})
		return e
	}
	if e := request("start", 3*time.Second); e != nil {
		t.Fatal(e)
	}
	if e := request("slow", 10*time.Millisecond); e == nil || errors.Is(e, context.Canceled) {
		t.Fatal("timeout", e)
	}
	for _, id := range []string{"panic", "bad"} {
		if request(id, time.Second) == nil {
			t.Fatal(id)
		}
	}
	if e := request("recover", time.Second); e != nil {
		t.Fatal(e)
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if len(x.cache) != 1 {
		t.Fatal("expected a single physical remote PID", x.cache)
	}
	for k := range x.cache {
		if k.name != schedulerActorName { t.Fatal("unexpected actor PID", k) }
	}
}
