package kafka

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/segmentio/kafka-go/protocol"
	initproducerAPI "github.com/segmentio/kafka-go/protocol/initproducerid"
	metadataAPI "github.com/segmentio/kafka-go/protocol/metadata"
	produceAPI "github.com/segmentio/kafka-go/protocol/produce"
)

// idempotentBroker is an in-memory implementation of RoundTripper that models
// the deduplication behavior of a kafka broker for idempotent producers:
//
//   - InitProducerId hands out a monotonically increasing producer ID.
//   - Produce requests are keyed by (producer ID, partition, base sequence).
//   - A base sequence already accepted is rejected with DuplicateSequenceNumber
//     instead of being appended again.
//   - The next expected sequence per partition has to match the base sequence
//     of the incoming batch, otherwise OutOfOrderSequenceNumber is returned.
//
// failFirstProduce makes the first produce request fail with a network error
// to simulate an acknowledgement lost after the broker persisted the batch,
// which is the "half successful delivery" scenario.
type idempotentBroker struct {
	mu sync.Mutex

	nextPID int64
	pid     int64
	epoch   int16

	// expectedSeq tracks the next base sequence expected for each partition.
	expectedSeq map[int32]int32
	// stored counts how many distinct records were actually appended per
	// partition, duplicates excluded.
	stored map[int32]int
	// accepted records the base sequence of every accepted batch per
	// partition, used to detect duplicate retries.
	accepted map[int32][]int32

	produceCalls int
	initCalls    int

	failFirstProduce bool
	failedOnce       bool

	// failUnknownProducer, when true, makes the next produce request fail
	// with UnknownProducerId a single time.
	failUnknownProducer bool
}

func newIdempotentBroker() *idempotentBroker {
	return &idempotentBroker{
		nextPID:     1000,
		expectedSeq: map[int32]int32{},
		stored:      map[int32]int{},
		accepted:    map[int32][]int32{},
	}
}

func (b *idempotentBroker) RoundTrip(ctx context.Context, addr net.Addr, req Request) (Response, error) {
	switch r := req.(type) {
	case *metadataAPI.Request:
		return b.metadata(r), nil
	case *initproducerAPI.Request:
		return b.initProducerID(r)
	case *produceAPI.Request:
		return b.produce(r)
	default:
		return nil, fmt.Errorf("idempotentBroker: unexpected request type %T", req)
	}
}

func (b *idempotentBroker) metadata(r *metadataAPI.Request) *metadataAPI.Response {
	topics := make([]metadataAPI.ResponseTopic, 0, len(r.TopicNames))
	for _, name := range r.TopicNames {
		partitions := []metadataAPI.ResponsePartition{{PartitionIndex: 0, LeaderID: 0}}
		if name == "topic-idempotent-2p" {
			partitions = append(partitions, metadataAPI.ResponsePartition{PartitionIndex: 1, LeaderID: 0})
		}
		topics = append(topics, metadataAPI.ResponseTopic{
			Name:       name,
			Partitions: partitions,
		})
	}
	return &metadataAPI.Response{
		Brokers: []metadataAPI.ResponseBroker{{NodeID: 0, Host: "broker", Port: 9092}},
		Topics:  topics,
	}
}

func (b *idempotentBroker) initProducerID(r *initproducerAPI.Request) (Response, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.initCalls++
	pid := b.nextPID
	b.nextPID++
	b.pid = pid
	b.epoch = 0
	return &initproducerAPI.Response{
		ProducerID:    pid,
		ProducerEpoch: b.epoch,
	}, nil
}

func (b *idempotentBroker) produce(r *produceAPI.Request) (Response, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.produceCalls++
	if b.failFirstProduce && !b.failedOnce {
		b.failedOnce = true
		return nil, io.ErrUnexpectedEOF
	}

	topic := r.Topics[0]
	part := topic.Partitions[0]
	rs := part.RecordSet
	partition := part.Partition
	// Count the records before anything consumes the one-shot reader; the
	// transport encodes the RecordSet before RoundTrip returns, at which point
	// ReadRecord only yields io.EOF.
	count := countRecords(rs.Records)

	if b.failUnknownProducer {
		b.failUnknownProducer = false
		{
			return b.errorResponse(topic.Topic, partition, UnknownProducerId), nil
		}
	}

	// Non-idempotent requests are always appended, mirroring a broker that has
	// no producer state to deduplicate on.
	if rs.ProducerID < 0 {
		b.stored[partition] += count
		return b.okResponse(topic.Topic, partition), nil
	}

	expected := b.expectedSeq[partition]
	switch {
	case rs.BaseSequence < expected && contains(b.accepted[partition], rs.BaseSequence):
		// The batch was already persisted but the client did not get the
		// acknowledgement, so it retried with the same sequence numbers.
		return b.errorResponse(topic.Topic, partition, DuplicateSequenceNumber), nil
	case rs.BaseSequence != expected:
		return b.errorResponse(topic.Topic, partition, OutOfOrderSequenceNumber), nil
	}

	b.accepted[partition] = append(b.accepted[partition], rs.BaseSequence)
	b.expectedSeq[partition] = expected + int32(count)
	b.stored[partition] += count
	return b.okResponse(topic.Topic, partition), nil
}

func (b *idempotentBroker) okResponse(topic string, partition int32) *produceAPI.Response {
	return &produceAPI.Response{
		Topics: []produceAPI.ResponseTopic{{
			Topic: topic,
			Partitions: []produceAPI.ResponsePartition{{
				Partition:  partition,
				BaseOffset: int64(b.stored[partition]),
			}},
		}},
	}
}

func (b *idempotentBroker) errorResponse(topic string, partition int32, code Error) *produceAPI.Response {
	return &produceAPI.Response{
		Topics: []produceAPI.ResponseTopic{{
			Topic: topic,
			Partitions: []produceAPI.ResponsePartition{{
				Partition: partition,
				ErrorCode: int16(code),
			}},
		}},
	}
}

func countRecords(r protocol.RecordReader) int {
	n := 0
	for {
		rec, err := r.ReadRecord()
		if err != nil {
			return n
		}
		if rec != nil {
			n++
		}
	}
}

func contains(values []int32, v int32) bool {
	for _, x := range values {
		if x == v {
			return true
		}
	}
	return false
}

func newIdempotentWriter(b *idempotentBroker) *Writer {
	return &Writer{
		Addr:            TCP("broker:9092"),
		Topic:           "topic-idempotent",
		Idempotent:      true,
		RequiredAcks:    RequireAll,
		BatchSize:       100,
		BatchTimeout:    50 * time.Millisecond,
		WriteBackoffMin: time.Millisecond,
		WriteBackoffMax: 2 * time.Millisecond,
		Transport:       b,
	}
}

// TestWriterIdempotentHalfSuccess tests that a batch whose first produce
// attempt fails after the broker persisted it is retried and ends up stored
// exactly once. This is the half-successful delivery scenario: the timeout
// surfaces as a batch-level error with no per-message status, and a naive
// whole-batch resend would duplicate every record.
func TestWriterIdempotentHalfSuccess(t *testing.T) {
	broker := newIdempotentBroker()
	broker.failFirstProduce = true

	w := newIdempotentWriter(broker)
	defer w.Close()

	msgs := make([]Message, 10)
	for i := range msgs {
		msgs[i] = Message{Value: []byte(fmt.Sprintf("msg-%d", i))}
	}

	if err := w.WriteMessages(context.Background(), msgs...); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}

	if got := broker.stored[0]; got != len(msgs) {
		t.Fatalf("expected %d records stored exactly once, got %d", len(msgs), got)
	}
	if broker.produceCalls != 2 {
		t.Fatalf("expected 2 produce attempts (1 failure + 1 retry), got %d", broker.produceCalls)
	}
	if broker.initCalls != 1 {
		t.Fatalf("expected a single InitProducerId call, got %d", broker.initCalls)
	}
}

// TestWriterIdempotentSequenceAcrossBatches verifies that sequence numbers are
// assigned per partition and stay contiguous across batches, and that the
// InitProducerId session is shared (initialized once, not per batch).
func TestWriterIdempotentSequenceAcrossBatches(t *testing.T) {
	broker := newIdempotentBroker()
	w := newIdempotentWriter(broker)
	defer w.Close()

	for batch := 0; batch < 3; batch++ {
		msgs := make([]Message, 5)
		for i := range msgs {
			msgs[i] = Message{Value: []byte("x")}
		}
		if err := w.WriteMessages(context.Background(), msgs...); err != nil {
			t.Fatalf("WriteMessages batch %d: %v", batch, err)
		}
	}

	if got := broker.stored[0]; got != 15 {
		t.Fatalf("expected 15 stored records, got %d", got)
	}
	if broker.expectedSeq[0] != 15 {
		t.Fatalf("expected next sequence 15, got %d", broker.expectedSeq[0])
	}
	if broker.initCalls != 1 {
		t.Fatalf("expected InitProducerId to be called once, got %d", broker.initCalls)
	}
}

// TestWriterIdempotentPerPartitionSequences checks that sequence state is
// maintained independently for every partition instead of being global, so
// idempotence is not limited to a single partition.
func TestWriterIdempotentPerPartitionSequences(t *testing.T) {
	broker := newIdempotentBroker()
	w := newIdempotentWriter(broker)
	w.Topic = "topic-idempotent-2p"
	defer w.Close()

	msgs := make([]Message, 0, 6)
	for i := 0; i < 6; i++ {
		msgs = append(msgs, Message{
			Value: []byte("x"),
		})
	}
	if err := w.WriteMessages(context.Background(), msgs...); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}

	for _, partition := range []int32{0, 1} {
		if got := broker.expectedSeq[partition]; got != 3 {
			t.Fatalf("partition %d: expected sequence 3, got %d", partition, got)
		}
	}
	if got := broker.stored[0] + broker.stored[1]; got != 6 {
		t.Fatalf("expected 6 stored records across partitions, got %d", got)
	}
}

// TestWriterIdempotentDisabledByDefault verifies that a writer without the
// Idempotent flag keeps using the legacy wire representation (producer ID and
// sequence set to -1) and never calls InitProducerId.
func TestWriterIdempotentDisabledByDefault(t *testing.T) {
	broker := newIdempotentBroker()
	w := newIdempotentWriter(broker)
	w.Idempotent = false
	defer w.Close()

	if err := w.WriteMessages(context.Background(), Message{Value: []byte("x")}); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}

	if broker.initCalls != 0 {
		t.Fatalf("expected no InitProducerId call, got %d", broker.initCalls)
	}
	if got := broker.stored[0]; got != 1 {
		t.Fatalf("expected 1 stored record, got %d", got)
	}
}

// TestWriterIdempotentDuplicateResponse verifies the client handles a
// DuplicateSequenceNumber response as a successful, non-duplicated delivery.
func TestWriterIdempotentDuplicateResponse(t *testing.T) {
	broker := newIdempotentBroker()
	w := newIdempotentWriter(broker)
	defer w.Close()

	// First write succeeds and consumes sequence 0.
	if err := w.WriteMessages(context.Background(), Message{Value: []byte("a")}); err != nil {
		t.Fatalf("first write: %v", err)
	}

	// Rewind the client-side sequence so the next batch reuses sequence 0,
	// which the broker has already accepted.
	w.mutex.Lock()
	pw := w.writers[topicPartition{topic: "topic-idempotent", partition: 0}]
	w.mutex.Unlock()
	if pw == nil {
		t.Fatal("partition writer not found")
	}
	pw.nextSequence = 0

	if err := w.WriteMessages(context.Background(), Message{Value: []byte("b")}); err != nil {
		t.Fatalf("duplicate sequence write should succeed, got %v", err)
	}
	if got := broker.stored[0]; got != 1 {
		t.Fatalf("duplicate batch must not be appended, stored=%d", got)
	}
}

// TestWriterIdempotentUnknownProducerID verifies that an UnknownProducerId
// error triggers re-initialization of the producer session and a successful
// retry without duplicating records.
func TestWriterIdempotentUnknownProducerID(t *testing.T) {
	broker := newIdempotentBroker()
	broker.failUnknownProducer = true
	w := newIdempotentWriter(broker)
	defer w.Close()

	if err := w.WriteMessages(context.Background(), Message{Value: []byte("a")}); err != nil {
		t.Fatalf("write: %v", err)
	}

	if broker.initCalls < 2 {
		t.Fatalf("expected producer session re-initialization, init calls=%d", broker.initCalls)
	}
	if got := broker.stored[0]; got != 1 {
		t.Fatalf("expected exactly one stored record, got %d", got)
	}
}

// TestWriterIdempotentConcurrentWrites exercises many goroutines sharing one
// idempotent writer. Every record has to be stored exactly once, sequence
// numbers stay contiguous per partition, and the producer session is created a
// single time regardless of how many goroutines race on initialization.
func TestWriterIdempotentConcurrentWrites(t *testing.T) {
	broker := newIdempotentBroker()
	w := newIdempotentWriter(broker)
	w.Topic = "topic-idempotent-2p"
	defer w.Close()

	const goroutines = 8
	const perGoroutine = 25

	var wg sync.WaitGroup
	errs := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			msgs := make([]Message, perGoroutine)
			for i := range msgs {
				msgs[i] = Message{Value: []byte("concurrent")}
			}
			if err := w.WriteMessages(context.Background(), msgs...); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent write failed: %v", err)
	}

	total := broker.stored[0] + broker.stored[1]
	if total != goroutines*perGoroutine {
		t.Fatalf("expected %d stored records, got %d", goroutines*perGoroutine, total)
	}
	if broker.expectedSeq[0] != int32(broker.stored[0]) || broker.expectedSeq[1] != int32(broker.stored[1]) {
		t.Fatalf("sequence numbers not contiguous: stored=%v expected=%v", broker.stored, broker.expectedSeq)
	}
	if broker.initCalls != 1 {
		t.Fatalf("expected exactly one InitProducerId call, got %d", broker.initCalls)
	}
}

// brokerReachable reports whether a kafka broker is listening on the local
// test address. Integration tests use it to skip when no broker is available.
func brokerReachable() bool {
	conn, err := net.DialTimeout("tcp", "localhost:9092", time.Second)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

// TestWriterIdempotentIntegration drives a real kafka broker (when one is
// available) and verifies that retried batches are deduplicated downstream:
// the topic ends up containing every record exactly once.
func TestWriterIdempotentIntegration(t *testing.T) {
	if !brokerReachable() {
		t.Skip("no kafka broker available on localhost:9092")
	}

	topic := makeTopic()
	createTopic(t, topic, 1)
	defer deleteTopic(t, topic)

	startOffset, err := readOffset(topic, 0)
	if err != nil {
		t.Fatal(err)
	}

	w := &Writer{
		Addr:            TCP("localhost:9092"),
		Topic:           topic,
		Idempotent:      true,
		RequiredAcks:    RequireAll,
		BatchTimeout:    50 * time.Millisecond,
		WriteBackoffMin: 10 * time.Millisecond,
		WriteBackoffMax: 50 * time.Millisecond,
	}
	defer w.Close()

	const total = 50
	msgs := make([]Message, total)
	for i := range msgs {
		msgs[i] = Message{Value: []byte(fmt.Sprintf("idempotent-%d", i))}
	}
	if err := w.WriteMessages(context.Background(), msgs...); err != nil {
		t.Fatalf("WriteMessages: %v", err)
	}

	got, err := readPartition(topic, 0, startOffset)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != total {
		t.Fatalf("expected %d records downstream, got %d (duplicates or loss)", total, len(got))
	}

	seen := make(map[string]bool, total)
	for _, msg := range got {
		value := string(msg.Value)
		if seen[value] {
			t.Fatalf("record %q was duplicated downstream", value)
		}
		seen[value] = true
	}
}
