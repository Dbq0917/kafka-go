package kafka

import (
	"context"
	"io"
	"sync"
	"time"
)

// defaultAckCommitInterval is the interval at which an AckReader flushes the
// processed watermark to kafka when the program did not configure one.
const defaultAckCommitInterval = time.Second

// AckReader consumes messages from kafka with explicit acknowledgments,
// splitting the "fetch" and "commit" steps that ReadMessage couples together.
//
// Messages are delivered by FetchMessage and stay uncommitted until the
// program reports the outcome of its processing:
//
//   - Ack marks a message as fully processed. The offset becomes eligible
//     for committing once all previous offsets of the same partition have
//     been acked as well.
//   - Nack marks a message as failed and schedules it for redelivery. The
//     message is returned again by a later call to FetchMessage, while
//     messages after it keep flowing: only the committed offset waits at
//     the hole, processing of later messages is not blocked.
//
// Commits are not issued per message. Acks are folded into a per-partition
// watermark (the highest offset such that all offsets before it were acked),
// and the watermarks are flushed to kafka in batches at the interval
// configured by ReaderConfig.CommitInterval, so the number of commit round
// trips is independent of the message rate.
//
// Because offsets are only committed after Ack, a message that was delivered
// but not acked (for example because the process crashed mid-processing) is
// not lost: its offset was never committed and kafka redelivers it on the
// next generation. AckReader provides at-least-once delivery semantics;
// messages may be redelivered after a crash or a rebalance even if they were
// acked, when the batch carrying their offset had not been flushed yet.
//
// Note that a message which is nacked but never acked keeps a hole in the
// watermark of its partition. Later acked offsets are remembered so the
// watermark can jump past them once the hole is filled, which costs memory
// proportional to the distance between the hole and the newest message.
// Programs should bound the number of times a message is nacked (acking it
// to give up, or routing it to a dead letter queue) to keep that distance
// bounded.
type AckReader struct {
	source ackSource

	// ctx is canceled when the reader is closed, it terminates the fetch
	// loop and releases blocked calls to FetchMessage and Nack.
	ctx    context.Context
	cancel context.CancelFunc

	// fetched carries the messages and errors produced by the source, it is
	// closed by the fetch loop when it terminates.
	fetched chan fetchResult

	// redeliver carries nacked messages back to FetchMessage.
	redeliver chan Message

	// trackers holds the per-partition acknowledgment state.
	mutex    sync.Mutex
	trackers map[topicPartition]*ackTracker
}

// ackSource abstracts the message source used by an AckReader. *Reader
// implements it, and tests substitute fakes.
type ackSource interface {
	FetchMessage(ctx context.Context) (Message, error)
	CommitMessages(ctx context.Context, msgs ...Message) error
	Close() error
}

// fetchResult is the union of the values returned by the source's
// FetchMessage method.
type fetchResult struct {
	message Message
	err     error
}

// ackTracker tracks the acknowledgment state of a single partition.
type ackTracker struct {
	// next is the lowest offset that was not acked yet, which is also the
	// committable watermark: every offset below it has been processed.
	next int64
	// acked holds offsets at or above next that were acked out of order,
	// waiting for the holes below them to be filled.
	acked map[int64]struct{}
	// submitted is the last watermark handed to the commit queue, used to
	// avoid submitting the same offset twice.
	submitted int64
}

// NewAckReader constructs an AckReader consuming according to config.
//
// The configuration must set GroupID: committing offsets requires a consumer
// group, and NewAckReader panics otherwise. If CommitInterval is zero it is
// replaced by a default of one second, because synchronous commits would
// defeat the purpose of batching commits by watermark.
func NewAckReader(config ReaderConfig) *AckReader {
	if config.GroupID == "" {
		panic(errOnlyAvailableWithGroup)
	}

	if config.CommitInterval == 0 {
		config.CommitInterval = defaultAckCommitInterval
	}

	return newAckReader(NewReader(config), config.QueueCapacity)
}

// newAckReader builds an AckReader on top of an arbitrary source. A queue
// capacity of zero selects the same default as ReaderConfig.
func newAckReader(source ackSource, queueCapacity int) *AckReader {
	if queueCapacity == 0 {
		queueCapacity = 100
	}

	ctx, cancel := context.WithCancel(context.Background())
	ar := &AckReader{
		source:    source,
		ctx:       ctx,
		cancel:    cancel,
		fetched:   make(chan fetchResult),
		redeliver: make(chan Message, queueCapacity),
		trackers:  make(map[topicPartition]*ackTracker),
	}
	go ar.fetchLoop()
	return ar
}

// fetchLoop pumps messages out of the source until it fails or the reader is
// closed. Running the fetch in a dedicated goroutine lets FetchMessage give
// priority to redeliveries without spawning a goroutine per call.
func (ar *AckReader) fetchLoop() {
	defer close(ar.fetched)

	for {
		m, err := ar.source.FetchMessage(ar.ctx)
		if err == nil {
			ar.track(m)
		}

		select {
		case ar.fetched <- fetchResult{message: m, err: err}:
		case <-ar.ctx.Done():
			return
		}

		if err != nil {
			return
		}
	}
}

// FetchMessage returns the next message to process, blocking until one
// becomes available, an error occurs, or the context is canceled.
//
// Messages returned by FetchMessage are not committed; the program must call
// Ack or Nack once it is done processing them. Nacked messages are returned
// again by later calls to FetchMessage, ahead of newly fetched ones.
//
// The method returns io.EOF after the reader is closed.
func (ar *AckReader) FetchMessage(ctx context.Context) (Message, error) {
	// Give priority to redeliveries so that nacked messages are retried
	// promptly instead of piling up behind the fetch stream.
	select {
	case m := <-ar.redeliver:
		return m, nil
	default:
	}

	select {
	case m := <-ar.redeliver:
		return m, nil
	case res, ok := <-ar.fetched:
		if !ok {
			return Message{}, io.EOF
		}
		return res.message, res.err
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case <-ar.ctx.Done():
		return Message{}, io.EOF
	}
}

// Ack marks a message as successfully processed. Once every message before
// it in the same partition has been acked too, its offset joins the commit
// watermark and is flushed to kafka in the next commit batch.
//
// Ack is idempotent: acking a message whose offset was already committed is
// a no-op, which makes it safe to ack a redelivered message more than once.
func (ar *AckReader) Ack(ctx context.Context, msg Message) error {
	watermark, ok := ar.ack(msg)
	if !ok {
		return nil
	}

	// The source batches commits: with a Reader configured with a non-zero
	// CommitInterval this only enqueues the watermark, and the actual commit
	// requests are coalesced and sent periodically by the reader's commit
	// loop, so the cost of Ack does not depend on the message rate.
	return ar.source.CommitMessages(ctx, Message{
		Topic:     msg.Topic,
		Partition: msg.Partition,
		Offset:    watermark - 1,
	})
}

// Nack marks a message as failed and schedules it for redelivery: a later
// call to FetchMessage returns the message again.
//
// Nacking a message does not block the messages after it: they keep being
// delivered and acked normally. Only the committed offset waits, since kafka
// tracks a single offset per partition, the watermark cannot move past the
// nacked message until it is finally acked.
//
// Nack blocks if the redelivery queue is full, until FetchMessage drains it,
// the context is canceled, or the reader is closed.
func (ar *AckReader) Nack(ctx context.Context, msg Message) error {
	select {
	case ar.redeliver <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-ar.ctx.Done():
		return io.ErrClosedPipe
	}
}

// Close closes the reader, releasing the resources attached to it and
// flushing the last commit batch. Messages that were delivered but not acked
// are not committed and will be consumed again by the next generation.
func (ar *AckReader) Close() error {
	ar.cancel()
	return ar.source.Close()
}

// track registers a freshly fetched message, initializing the partition
// watermark on the first message seen for the partition. Redelivered
// messages carry offsets below the watermark and leave the tracker
// untouched.
func (ar *AckReader) track(msg Message) {
	key := topicPartition{topic: msg.Topic, partition: int32(msg.Partition)}

	ar.mutex.Lock()
	defer ar.mutex.Unlock()

	if _, ok := ar.trackers[key]; !ok {
		ar.trackers[key] = &ackTracker{
			next:      msg.Offset,
			acked:     make(map[int64]struct{}),
			submitted: msg.Offset,
		}
	}
}

// ack records the acknowledgment of msg and returns the commit watermark of
// its partition when it moved past the last submitted offset.
func (ar *AckReader) ack(msg Message) (watermark int64, ok bool) {
	key := topicPartition{topic: msg.Topic, partition: int32(msg.Partition)}

	ar.mutex.Lock()
	defer ar.mutex.Unlock()

	t, ok := ar.trackers[key]
	if !ok {
		// The message was never delivered by this reader (or its partition
		// was revoked); there is nothing to commit for it.
		return 0, false
	}

	switch {
	case msg.Offset < t.next:
		// Already committed, this is a duplicate ack.
	case msg.Offset == t.next:
		t.next++
		// Fill the holes that were acked out of order while this offset
		// was pending, so the watermark covers every offset below it.
		for {
			if _, ok := t.acked[t.next]; !ok {
				break
			}
			delete(t.acked, t.next)
			t.next++
		}
	default:
		t.acked[msg.Offset] = struct{}{}
	}

	if t.next > t.submitted {
		t.submitted = t.next
		return t.next, true
	}
	return 0, false
}

// watermark returns the committable offset of a partition: every offset
// below it has been acked. It reports whether the partition is known.
func (ar *AckReader) watermark(topic string, partition int) (int64, bool) {
	key := topicPartition{topic: topic, partition: int32(partition)}

	ar.mutex.Lock()
	defer ar.mutex.Unlock()

	t, ok := ar.trackers[key]
	if !ok {
		return 0, false
	}
	return t.next, true
}
