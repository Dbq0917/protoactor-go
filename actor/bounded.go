package actor

import (
	"log/slog"
	"sync"
	"sync/atomic"

	rbqueue "github.com/Workiva/go-datastructures/queue"
	"github.com/asynkron/protoactor-go/internal/queue/mpsc"
)

type boundedMailboxQueue struct {
	userMailbox *rbqueue.RingBuffer
	dropping    bool
	capacity    int
	mu          sync.Mutex
	onDrop      func(message interface{}, reason error)
}

func (q *boundedMailboxQueue) Push(m interface{}) error {
	q.mu.Lock()

	capacity := q.capacity
	if capacity <= 0 {
		capacity = int(q.userMailbox.Cap())
		if capacity > 1 {
			capacity--
		}
	}

	var (
		dropped    interface{}
		hasDropped bool
	)

	if q.userMailbox.Len() >= uint64(capacity) {
		if !q.dropping {
			q.mu.Unlock()
			return ErrMailboxFull
		}

		var err error
		dropped, err = q.userMailbox.Get()
		if err != nil {
			q.mu.Unlock()
			return err
		}
		hasDropped = true
	}

	accepted, err := q.userMailbox.Offer(m)
	q.mu.Unlock()

	if hasDropped && q.onDrop != nil {
		q.onDrop(dropped, ErrMailboxDropped)
	}

	if err != nil {
		return err
	}
	if !accepted {
		return ErrMailboxFull
	}

	return nil
}

func (q *boundedMailboxQueue) Pop() interface{} {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.userMailbox.Len() > 0 {
		m, err := q.userMailbox.Get()
		if err != nil {
			slog.Default().Error("bounded mailbox failed to dequeue message", slog.Any("error", err))
			return nil
		}

		return m
	}

	return nil
}

// Bounded returns a producer which creates a bounded mailbox of the specified size.
func Bounded(size int, mailboxStats ...MailboxMiddleware) MailboxProducer {
	return bounded(size, false, mailboxStats...)
}

// BoundedDropping returns a producer which creates a bounded mailbox of the specified size that drops front element on push.
func BoundedDropping(size int, mailboxStats ...MailboxMiddleware) MailboxProducer {
	return bounded(size, true, mailboxStats...)
}

func bounded(size int, dropping bool, mailboxStats ...MailboxMiddleware) MailboxProducer {
	return func() Mailbox {
		q := &boundedMailboxQueue{
			userMailbox: rbqueue.NewRingBuffer(uint64(size)),
			dropping:    dropping,
			capacity:    size,
		}

		mailbox := &defaultMailbox{
			systemMailbox: mpsc.New(),
			userMailbox:   q,
			middlewares:   mailboxStats,
		}

		q.onDrop = func(message interface{}, reason error) {
			atomic.AddInt32(&mailbox.userMessages, -1)
			mailbox.sendToDeadLetter(message, reason.Error())
		}

		return mailbox
	}
}
