package taskapi

import (
	"github.com/10wvw01/data-pool/pkg/datasdk"
	"github.com/10wvw01/node-scheduler/common/model"
)

type ObjRef = taskapi.ObjRef
type PID = taskapi.PID
type Task = taskapi.Task
type Event = taskapi.Event
type Message = taskapi.Message
type DataSDK = datasdk.DataSDK
type NotifyError = datasdk.NotifyError
type Actor interface {
	OnMessage(m Message)
}
type FuncHandler = func(Task, *DataSDK) error
type MessageBuilder = func(Event, *DataSDK) (any, error)
