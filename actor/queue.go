package actor

import "errors"

var (
	// ErrMailboxFull is returned when a bounded mailbox has no capacity left for a message.
	ErrMailboxFull = errors.New("mailbox full")
	// ErrMailboxDropped is returned when a dropping mailbox evicts its oldest message to make room.
	ErrMailboxDropped = errors.New("mailbox dropped oldest message")
)

type queue interface {
	Push(interface{}) error
	Pop() interface{}
}
