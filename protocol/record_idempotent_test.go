package protocol

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"
)

// decodeRecordSet mirrors how the kafka protocol layer decodes a record set:
// the decoder is bounded by the message body length, which is the value carried
// by the leading 4-byte size prefix (the prefix itself is excluded).
func decodeRecordSet(t *testing.T, buf *bytes.Buffer) RecordSet {
	t.Helper()
	bodySize := int(binary.BigEndian.Uint32(buf.Bytes()[:4]))
	d := &decoder{reader: buf, remain: 4 + bodySize}
	var rs RecordSet
	if _, err := rs.ReadFrom(d); err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	return rs
}

func TestRecordSetIdempotentFieldsRoundTrip(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	original := RecordSet{
		Version:       2,
		ProducerID:    42,
		ProducerEpoch: 7,
		BaseSequence:  100,
		Records: NewRecordReader(
			Record{Time: now, Value: NewBytes([]byte("msg-0"))},
			Record{Time: now.Add(time.Millisecond), Value: NewBytes([]byte("msg-1"))},
		),
	}

	var buf bytes.Buffer
	if _, err := original.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}

	decoded := decodeRecordSet(t, &buf)

	stream, ok := decoded.Records.(*RecordStream)
	if !ok {
		t.Fatalf("expected *RecordStream, got %T", decoded.Records)
	}
	// The record stream wraps a single RecordBatch; assert on its producer
	// state which the broker uses for deduplication.
	if len(stream.Records) != 1 {
		t.Fatalf("expected 1 underlying batch, got %d", len(stream.Records))
	}
	found, ok := stream.Records[0].(*RecordBatch)
	if !ok {
		t.Fatalf("expected *RecordBatch, got %T", stream.Records[0])
	}

	if found.ProducerID != original.ProducerID {
		t.Errorf("producer id mismatch: want=%d got=%d", original.ProducerID, found.ProducerID)
	}
	if found.ProducerEpoch != original.ProducerEpoch {
		t.Errorf("producer epoch mismatch: want=%d got=%d", original.ProducerEpoch, found.ProducerEpoch)
	}
	if found.BaseSequence != original.BaseSequence {
		t.Errorf("base sequence mismatch: want=%d got=%d", original.BaseSequence, found.BaseSequence)
	}
}

func TestRecordSetDefaultsToNonIdempotent(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	rs := RecordSet{
		Version:       2,
		ProducerID:    -1,
		ProducerEpoch: -1,
		BaseSequence:  -1,
		Records: NewRecordReader(
			Record{Time: now, Value: NewBytes([]byte("msg-0"))},
		),
	}

	var buf bytes.Buffer
	if _, err := rs.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}

	decoded := decodeRecordSet(t, &buf)

	if decoded.ProducerID != -1 {
		t.Errorf("expected default producer id -1, got %d", decoded.ProducerID)
	}
	if decoded.ProducerEpoch != -1 {
		t.Errorf("expected default producer epoch -1, got %d", decoded.ProducerEpoch)
	}
	if decoded.BaseSequence != -1 {
		t.Errorf("expected default base sequence -1, got %d", decoded.BaseSequence)
	}
}

// TestRecordSetProducerIDZero verifies that a producer ID of zero, which is a
// valid broker-assigned value, is not confused with the -1 "not set" sentinel.
func TestRecordSetProducerIDZero(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	rs := RecordSet{
		Version:       2,
		ProducerID:    0,
		ProducerEpoch: 0,
		BaseSequence:  0,
		Records: NewRecordReader(
			Record{Time: now, Value: NewBytes([]byte("msg-0"))},
		),
	}

	var buf bytes.Buffer
	if _, err := rs.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo: %v", err)
	}

	decoded := decodeRecordSet(t, &buf)

	if decoded.ProducerID != 0 || decoded.ProducerEpoch != 0 || decoded.BaseSequence != 0 {
		t.Errorf("expected (0,0,0), got (%d,%d,%d)", decoded.ProducerID, decoded.ProducerEpoch, decoded.BaseSequence)
	}
}
