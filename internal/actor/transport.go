package actor

import (
	"context"
	"errors"
	"github.com/10wvw01/node-scheduler/internal/actor/pb"
	"google.golang.org/protobuf/proto"
)

const (
	Event     = "event-actor"
	Task      = "task-actor"
	Resource  = "resource-actor"
	Discovery = "discovery-actor"
)

type Address struct{ NodeID, ActorName string }
type Message interface{ Kind() string }
type Handler func(context.Context, Message) (Message, error)
type ActorTransport interface {
	Register(string, Handler) error
	Start(context.Context) error
	Send(context.Context, Address, Message) error
	Request(context.Context, Address, Message) (Message, error)
	Stop(context.Context) error
}
type Packet struct {
	Name     string
	From, To *pb.NodeRef
	Body     proto.Message
}

func (p Packet) Kind() string { return p.Name }

type Spec struct {
	Actor, Reply      string
	Request, Response proto.Message
}

var Protocol = map[string]Spec{
	"Discovery.Register": {Discovery, "RegisterAck", &pb.MemberHello{}, &pb.RegisterAck{}},
	"Discovery.Sync":     {Discovery, "Sync", &pb.Sync{}, &pb.Sync{}},
	"Resource.Report":    {Resource, "", &pb.ResourceReport{}, nil},
	"Task.Handoff":       {Task, "HandoffAck", &pb.RemoteTask{}, &pb.HandoffAck{}},
	"Task.Resolve":       {Task, "ResolveReply", &pb.Resolve{}, &pb.ResolveReply{}},
	"Task.Accepted":      {Task, "StatusAck", &pb.TaskStatus{}, &pb.StatusAck{}},
	"Task.Completed":     {Task, "StatusAck", &pb.TaskStatus{}, &pb.StatusAck{}},
	"Task.Callback":      {Task, "MessageAck", &pb.Callback{}, &pb.MessageAck{}},
}

func Decode(data []byte, typ proto.Message) (proto.Message, error) {
	if typ == nil {
		return nil, errors.New("INVALID_PAYLOAD")
	}
	v := typ.ProtoReflect().New().Interface()
	if proto.Unmarshal(data, v) != nil {
		return nil, errors.New("INVALID_PAYLOAD")
	}
	return v, nil
}
