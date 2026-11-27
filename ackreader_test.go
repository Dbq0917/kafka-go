package kafka

import (
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeAckSource is an in-memory ackSource used to test AckReader without a
// kafka broker.
type fakeAckSource struct {
	fetch  chan fetchResult
	closed chan struct{}

	mu      sync.Mutex
	commits []Message
}

func newFakeAckSource() *fakeAckSource {
	return &fakeAckSource{
		fetch:  make(chan fetchResult, 16),
		closed: make(chan struct{}),
	}
}

func (f *fakeAckSource) FetchMessage(ctx context.Context) (Message, error) {
	select {
	case res := <-f.fetch:
		return res.message, res.err
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case <-f.closed:
		return Message{}, io.EOF
	}
}

func (f *fakeAckSource) CommitMessages(ctx context.Context, msgs ...Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commits = append(f.commits, msgs...)
	return nil
}

func (f *fakeAckSource) Close() error {
	close(f.closed)
	return nil
}

func (f *fakeAckSource) send(msgs ...Message) {
	for _, m := range msgs {
		f.fetch <- fetchResult{message: m}
	}
}

func (f *fakeAckSource) committed() []Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Message(nil), f.commits...)
}

func ackTestMessage(offset int64) Message {
	return Message{Topic: "topic", Partition: 0, Offset: offset}
}

func TestAckReaderCommitsOnlyAfterAck(t *testing.T) {
	source := newFakeAckSource()
	ar := newAckReader(source, 10)
	defer ar.Close()

	ctx := context.Background()
	source.send(ackTestMessage(0), ackTestMessage(1))

	// Fetching alone must not commit anything, unlike ReadMessage.
	m0, err := ar.FetchMessage(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), m0.Offset)

	m1, err := ar.FetchMessage(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), m1.Offset)

	require.Empty(t, source.committed())

	// Acking commits the watermark, one offset past the acked message.
	require.NoError(t, ar.Ack(ctx, m0))
	require.Equal(t, []Message{ackTestMessage(0)}, source.committed())

	require.NoError(t, ar.Ack(ctx, m1))
	require.Equal(t, []Message{ackTestMessage(0), ackTestMessage(1)}, source.committed())
}

func TestAckReaderOutOfOrderAcksCommitContiguousWatermark(t *testing.T) {
	source := newFakeAckSource()
	ar := newAckReader(source, 10)
	defer ar.Close()

	ctx := context.Background()
	source.send(ackTestMessage(0), ackTestMessage(1), ackTestMessage(2), ackTestMessage(3))

	msgs := make([]Message, 4)
	for i := range msgs {
		m, err := ar.FetchMessage(ctx)
		require.NoError(t, err)
		msgs[i] = m
	}

	// Ack everything but offset 1: the watermark must stay at 1, the hole
	// left by the missing offset blocks the commit but not the acks.
	require.NoError(t, ar.Ack(ctx, msgs[0]))
	require.NoError(t, ar.Ack(ctx, msgs[2]))
	require.NoError(t, ar.Ack(ctx, msgs[3]))
	require.Equal(t, []Message{ackTestMessage(0)}, source.committed())

	watermark, ok := ar.watermark("topic", 0)
	require.True(t, ok)
	require.Equal(t, int64(1), watermark)

	// Filling the hole makes the watermark jump past every offset that was
	// acked behind it, in a single commit.
	require.NoError(t, ar.Ack(ctx, msgs[1]))
	require.Equal(t, []Message{ackTestMessage(0), ackTestMessage(3)}, source.committed())

	watermark, ok = ar.watermark("topic", 0)
	require.True(t, ok)
	require.Equal(t, int64(4), watermark)
}

func TestAckReaderNackRedeliversWithoutBlockingLaterMessages(t *testing.T) {
	source := newFakeAckSource()
	ar := newAckReader(source, 10)
	defer ar.Close()

	ctx := context.Background()
	source.send(ackTestMessage(0), ackTestMessage(1), ackTestMessage(2))

	m0, err := ar.FetchMessage(ctx)
	require.NoError(t, err)
	m1, err := ar.FetchMessage(ctx)
	require.NoError(t, err)
	m2, err := ar.FetchMessage(ctx)
	require.NoError(t, err)

	// Fail offset 1, keep processing the messages after it.
	require.NoError(t, ar.Nack(ctx, m1))
	require.NoError(t, ar.Ack(ctx, m0))
	require.NoError(t, ar.Ack(ctx, m2))

	// The nacked message is redelivered ahead of newly fetched messages.
	source.send(ackTestMessage(3))
	redelivered, err := ar.FetchMessage(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), redelivered.Offset)

	// The watermark was stuck at the hole the whole time.
	require.Equal(t, []Message{ackTestMessage(0)}, source.committed())

	// Once the redelivered message is acked, the watermark jumps past the
	// offsets that were processed behind the hole.
	require.NoError(t, ar.Ack(ctx, redelivered))
	require.Equal(t, []Message{ackTestMessage(0), ackTestMessage(2)}, source.committed())
}

func TestAckReaderDuplicateAckIsIgnored(t *testing.T) {
	source := newFakeAckSource()
	ar := newAckReader(source, 10)
	defer ar.Close()

	ctx := context.Background()
	source.send(ackTestMessage(0), ackTestMessage(1))

	m0, err := ar.FetchMessage(ctx)
	require.NoError(t, err)
	m1, err := ar.FetchMessage(ctx)
	require.NoError(t, err)

	require.NoError(t, ar.Ack(ctx, m0))
	require.NoError(t, ar.Ack(ctx, m1))
	// A redelivered copy of m0 acked again must not move anything.
	require.NoError(t, ar.Ack(ctx, m0))

	require.Equal(t, []Message{ackTestMessage(0), ackTestMessage(1)}, source.committed())
}

func TestAckReaderCloseReleasesFetchMessage(t *testing.T) {
	source := newFakeAckSource()
	ar := newAckReader(source, 10)

	done := make(chan error, 1)
	go func() {
		_, err := ar.FetchMessage(context.Background())
		done <- err
	}()

	// Give FetchMessage a chance to block before closing.
	time.Sleep(10 * time.Millisecond)
	require.NoError(t, ar.Close())

	select {
	case err := <-done:
		require.Equal(t, io.EOF, err)
	case <-time.After(10 * time.Second):
		t.Fatal("FetchMessage was not released by Close")
	}
}

func TestAckReaderNackUnblocksOnClose(t *testing.T) {
	source := newFakeAckSource()
	ar := newAckReader(source, 1)

	ctx := context.Background()
	require.NoError(t, ar.Nack(ctx, ackTestMessage(0)))

	// The redelivery queue is now full, Nack must block until Close.
	done := make(chan error, 1)
	go func() {
		done <- ar.Nack(ctx, ackTestMessage(1))
	}()

	time.Sleep(10 * time.Millisecond)
	require.NoError(t, ar.Close())

	select {
	case err := <-done:
		require.Equal(t, io.ErrClosedPipe, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Nack was not released by Close")
	}
}

func TestNewAckReaderRequiresGroupID(t *testing.T) {
	require.Panics(t, func() {
		NewAckReader(ReaderConfig{Brokers: []string{"localhost:9092"}, Topic: "topic"})
	})
}

func TestNewAckReaderDefaultsCommitInterval(t *testing.T) {
	config := ReaderConfig{
		Brokers: []string{"localhost:9092"},
		Topic:   "topic",
		GroupID: "group",
	}
	ar := NewAckReader(config)
	defer ar.Close()

	r, ok := ar.source.(*Reader)
	require.True(t, ok)
	require.Equal(t, defaultAckCommitInterval, r.config.CommitInterval)
}
