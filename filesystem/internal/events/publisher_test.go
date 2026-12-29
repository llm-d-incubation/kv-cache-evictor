//nolint:testpackage // tests exercise the internal publisher wire helper.
package events

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"
	"github.com/vmihailenco/msgpack/v5/msgpcode"
)

var testEndpointSeq atomic.Uint64

func uniqueEndpoint(name string) string {
	return fmt.Sprintf("inproc://pvc-evictor-%s-%d", name, testEndpointSeq.Add(1))
}

func intPtr(v int) *int {
	return &v
}

func TestPublisherSendsBlockRemovedEvent(t *testing.T) {
	ctx, publisher, subscriber := setupPubSub(t, "kv@SHARED_STORAGE@test-model")
	if err := publisher.PublishBlockRemovedBatch(ctx, "test-model", []BlockRemovedEvent{{BlockHashes: []uint64{42}}}); err != nil {
		t.Fatal(err)
	}

	msg := recvOne(t, ctx, subscriber)
	assertBlockRemovedFrame(t, msg, "kv@SHARED_STORAGE@test-model", 1, []decodedBlockRemoved{
		{fieldCount: 3, blockHashes: []uint64{42}, medium: "SHARED_STORAGE"},
	})
}

// The service closes the publisher right after the deleter's final flush.
// Events published just before Close must still reach the subscriber.
func TestCloseDeliversRecentlyQueuedEvents(t *testing.T) {
	endpoint := uniqueEndpoint("close-drain-test")
	const wantEvents = 3

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	publisher, err := NewPublisher(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}

	subscriber := zmq4.NewSub(ctx)
	defer func() { _ = subscriber.Close() }()
	if err := subscriber.SetOption(zmq4.OptionSubscribe, "kv@SHARED_STORAGE@test-model"); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Dial(endpoint); err != nil {
		t.Fatal(err)
	}
	waitForSubscription(t, publisher, "kv@SHARED_STORAGE@test-model")

	var received atomic.Int64
	go func() {
		for {
			if _, err := subscriber.Recv(); err != nil {
				return
			}
			received.Add(1)
		}
	}()

	for blockHash := range uint64(wantEvents) {
		if err := publisher.PublishBlockRemovedBatch(ctx, "test-model", []BlockRemovedEvent{{BlockHashes: []uint64{blockHash}}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := publisher.Close(); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for received.Load() < wantEvents && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := received.Load(); got != wantEvents {
		t.Fatalf("subscriber received %d events, want %d", got, wantEvents)
	}
}

func TestCloseIsIdempotentAndStopsPublishing(t *testing.T) {
	endpoint := uniqueEndpoint("close-twice-test")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	publisher, err := NewPublisher(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if err := publisher.Close(); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Close(); err != nil {
		t.Fatalf("second Close returned %v, want nil", err)
	}
	if err := publisher.PublishBlockRemovedBatch(ctx, "test-model", []BlockRemovedEvent{{BlockHashes: []uint64{1}}}); err != nil {
		t.Fatalf("publish after Close returned %v, want nil", err)
	}
}

type decodedBlockRemoved struct {
	fieldCount  int
	blockHashes []uint64
	medium      string
	groupIdx    *int
}

func assertBlockRemovedFrame(t *testing.T, msg zmq4.Msg, wantTopic string, wantSeq uint64, want []decodedBlockRemoved) {
	t.Helper()
	if len(msg.Frames) != 3 {
		t.Fatalf("got %d frames, want 3", len(msg.Frames))
	}
	if topic := string(msg.Frames[0]); topic != wantTopic {
		t.Fatalf("topic = %q, want %q", topic, wantTopic)
	}
	if len(msg.Frames[1]) != 8 {
		t.Fatalf("sequence frame len = %d, want 8", len(msg.Frames[1]))
	}
	if got := binary.BigEndian.Uint64(msg.Frames[1]); got != wantSeq {
		t.Fatalf("sequence = %d, want %d", got, wantSeq)
	}
	decoded, err := decodeRouterBlockRemovedBatch(msg.Frames[2])
	if err != nil {
		t.Fatalf("router decoder rejected payload: %v", err)
	}
	assertDecodedEvents(t, decoded, want)
}

func assertDecodedEvents(t *testing.T, got, want []decodedBlockRemoved) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("decoded %d events, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.fieldCount != w.fieldCount ||
			g.medium != w.medium ||
			!slices.Equal(g.blockHashes, w.blockHashes) ||
			(w.groupIdx == nil) != (g.groupIdx == nil) ||
			(w.groupIdx != nil && *g.groupIdx != *w.groupIdx) {
			t.Fatalf("event[%d] = %+v, want %+v", i, g, w)
		}
	}
}

// decodeRouterBlockRemovedBatch mirrors llm-d-router's EventBatch and
// vllmBlockRemovedFieldDecoders ([tag, block_hashes, medium, group_idx, ...]).
func decodeRouterBlockRemovedBatch(payload []byte) ([]decodedBlockRemoved, error) {
	dec := msgpack.NewDecoder(bytes.NewReader(payload))
	batchLen, err := dec.DecodeArrayLen()
	if err != nil || batchLen != 3 {
		return nil, fmt.Errorf("batch len=%d err=%w", batchLen, err)
	}
	if _, err := dec.DecodeFloat64(); err != nil {
		return nil, fmt.Errorf("timestamp: %w", err)
	}
	eventCount, err := dec.DecodeArrayLen()
	if err != nil || eventCount < 0 {
		return nil, fmt.Errorf("events len=%d err=%w", eventCount, err)
	}
	decoded := make([]decodedBlockRemoved, 0, eventCount)
	for i := range eventCount {
		event, err := decodeRouterBlockRemovedEvent(dec)
		if err != nil {
			return nil, fmt.Errorf("event[%d]: %w", i, err)
		}
		decoded = append(decoded, event)
	}
	if isNil, err := decodeMsgpackNil(dec); err != nil || !isNil {
		return nil, fmt.Errorf("data parallel rank nil=%v err=%v", isNil, err)
	}
	return decoded, nil
}

func decodeRouterBlockRemovedEvent(dec *msgpack.Decoder) (decodedBlockRemoved, error) {
	fieldCount, err := dec.DecodeArrayLen()
	if err != nil || fieldCount < 2 {
		return decodedBlockRemoved{}, fmt.Errorf("BlockRemoved len=%d err=%w", fieldCount, err)
	}
	if tag, err := dec.DecodeString(); err != nil || tag != "BlockRemoved" {
		return decodedBlockRemoved{}, fmt.Errorf("tag=%q err=%w", tag, err)
	}
	out := decodedBlockRemoved{fieldCount: fieldCount}
	hashCount, err := dec.DecodeArrayLen()
	if err != nil || hashCount < 0 {
		return decodedBlockRemoved{}, fmt.Errorf("block_hashes len=%d err=%w", hashCount, err)
	}
	out.blockHashes = make([]uint64, 0, hashCount)
	for range hashCount {
		hash, err := dec.DecodeUint64()
		if err != nil {
			return decodedBlockRemoved{}, fmt.Errorf("block_hash: %w", err)
		}
		out.blockHashes = append(out.blockHashes, hash)
	}
	if fieldCount >= 3 {
		if isNil, err := decodeMsgpackNil(dec); err != nil {
			return decodedBlockRemoved{}, err
		} else if !isNil {
			if out.medium, err = dec.DecodeString(); err != nil {
				return decodedBlockRemoved{}, fmt.Errorf("medium: %w", err)
			}
		}
	}
	if fieldCount >= 4 {
		if isNil, err := decodeMsgpackNil(dec); err != nil {
			return decodedBlockRemoved{}, err
		} else if !isNil {
			value, err := decodeMsgpackInt(dec)
			if err != nil || value < 0 {
				return decodedBlockRemoved{}, fmt.Errorf("group_idx=%d err=%w", value, err)
			}
			out.groupIdx = &value
		}
	}
	for range max(fieldCount-4, 0) {
		if err := dec.Skip(); err != nil {
			return decodedBlockRemoved{}, err
		}
	}
	return out, nil
}

func decodeMsgpackNil(dec *msgpack.Decoder) (bool, error) {
	code, err := dec.PeekCode()
	if err != nil || code != msgpcode.Nil {
		return false, err
	}
	return true, dec.DecodeNil()
}

func decodeMsgpackInt(dec *msgpack.Decoder) (int, error) {
	code, err := dec.PeekCode()
	if err != nil {
		return 0, err
	}
	if code <= msgpcode.PosFixedNumHigh || code == msgpcode.Uint8 || code == msgpcode.Uint16 ||
		code == msgpcode.Uint32 || code == msgpcode.Uint64 {
		value, err := dec.DecodeUint64()
		if err != nil {
			return 0, err
		}
		if value > math.MaxInt {
			return 0, fmt.Errorf("integer %d is outside the platform int range", value)
		}
		return int(value), nil
	}
	value, err := dec.DecodeInt64()
	if err != nil {
		return 0, err
	}
	return int(value), nil
}

func publisherSequence(p *Publisher) uint64 {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.sequence
}

func waitForSubscription(t *testing.T, publisher *Publisher, wantTopic string) {
	t.Helper()
	publisher.mutex.Lock()
	socket := publisher.socket
	publisher.mutex.Unlock()
	topicsSocket, ok := socket.(zmq4.Topics)
	if !ok {
		t.Fatalf("publisher socket %T does not implement zmq4.Topics", socket)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Contains(topicsSocket.Topics(), wantTopic) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for subscription %q (topics=%v)", wantTopic, topicsSocket.Topics())
}

func setupPubSub(t *testing.T, topic string) (context.Context, *Publisher, zmq4.Socket) {
	t.Helper()
	endpoint := uniqueEndpoint(t.Name())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)

	publisher, err := NewPublisher(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = publisher.Close() })

	subscriber := zmq4.NewSub(ctx)
	t.Cleanup(func() { _ = subscriber.Close() })
	if err := subscriber.SetOption(zmq4.OptionSubscribe, topic); err != nil {
		t.Fatal(err)
	}
	if err := subscriber.Dial(endpoint); err != nil {
		t.Fatal(err)
	}
	waitForSubscription(t, publisher, topic)
	return ctx, publisher, subscriber
}

func recvOne(t *testing.T, ctx context.Context, subscriber zmq4.Socket) zmq4.Msg {
	t.Helper()
	messages := make(chan zmq4.Msg, 1)
	errs := make(chan error, 1)
	go func() {
		msg, err := subscriber.Recv()
		if err != nil {
			errs <- err
			return
		}
		messages <- msg
	}()
	select {
	case msg := <-messages:
		return msg
	case err := <-errs:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("timeout waiting for storage event")
	}
	return zmq4.Msg{}
}

func TestPublishBlockRemovedBatchWireFormat(t *testing.T) {
	tests := []struct {
		name           string
		groupIdx       *int
		wantFieldCount int
		wantGroupIdx   *int
	}{
		{name: "groupless omits fourth element", groupIdx: nil, wantFieldCount: 3, wantGroupIdx: nil},
		{name: "group zero encodes four elements", groupIdx: intPtr(0), wantFieldCount: 4, wantGroupIdx: intPtr(0)},
		{name: "group two encodes four elements", groupIdx: intPtr(2), wantFieldCount: 4, wantGroupIdx: intPtr(2)},
		{name: "group MaxInt encodes four elements", groupIdx: intPtr(math.MaxInt), wantFieldCount: 4, wantGroupIdx: intPtr(math.MaxInt)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, publisher, subscriber := setupPubSub(t, "kv@SHARED_STORAGE@test-model")
			err := publisher.PublishBlockRemovedBatch(ctx, "test-model", []BlockRemovedEvent{
				{BlockHashes: []uint64{42, 43}, GroupIdx: test.groupIdx},
			})
			if err != nil {
				t.Fatal(err)
			}
			msg := recvOne(t, ctx, subscriber)
			assertBlockRemovedFrame(t, msg, "kv@SHARED_STORAGE@test-model", 1, []decodedBlockRemoved{
				{fieldCount: test.wantFieldCount, blockHashes: []uint64{42, 43}, medium: "SHARED_STORAGE", groupIdx: test.wantGroupIdx},
			})
		})
	}
}

func TestPublishBlockRemovedBatchMultiGroupSameModel(t *testing.T) {
	ctx, publisher, subscriber := setupPubSub(t, "kv@SHARED_STORAGE@test-model")
	err := publisher.PublishBlockRemovedBatch(ctx, "test-model", []BlockRemovedEvent{
		{BlockHashes: []uint64{20}, GroupIdx: intPtr(2)},
		{BlockHashes: []uint64{100}, GroupIdx: nil},
		{BlockHashes: []uint64{1}, GroupIdx: intPtr(0)},
		{BlockHashes: []uint64{21}, GroupIdx: intPtr(2)},
		{BlockHashes: []uint64{10}, GroupIdx: intPtr(1)},
		{BlockHashes: []uint64{101}, GroupIdx: nil},
	})
	if err != nil {
		t.Fatal(err)
	}

	msg := recvOne(t, ctx, subscriber)
	assertBlockRemovedFrame(t, msg, "kv@SHARED_STORAGE@test-model", 1, []decodedBlockRemoved{
		{fieldCount: 3, blockHashes: []uint64{100, 101}, medium: "SHARED_STORAGE", groupIdx: nil},
		{fieldCount: 4, blockHashes: []uint64{1}, medium: "SHARED_STORAGE", groupIdx: intPtr(0)},
		{fieldCount: 4, blockHashes: []uint64{10}, medium: "SHARED_STORAGE", groupIdx: intPtr(1)},
		{fieldCount: 4, blockHashes: []uint64{20, 21}, medium: "SHARED_STORAGE", groupIdx: intPtr(2)},
	})
}

type recordingSocket struct {
	zmq4.Socket
	mu   sync.Mutex
	msgs []zmq4.Msg
}

func (s *recordingSocket) Send(msg zmq4.Msg) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, msg)
	return nil
}

func (s *recordingSocket) Close() error {
	return nil
}

func (s *recordingSocket) sent() []zmq4.Msg {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.msgs)
}

func TestGroupBlockRemovedEventsFastPathAndValidation(t *testing.T) {
	alreadyGrouped := []BlockRemovedEvent{
		{BlockHashes: []uint64{1}, GroupIdx: nil},
		{BlockHashes: []uint64{2}, GroupIdx: intPtr(0)},
		{BlockHashes: []uint64{3}, GroupIdx: intPtr(2)},
	}
	got, err := GroupBlockRemovedEvents(alreadyGrouped)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(alreadyGrouped) || &got[0] != &alreadyGrouped[0] {
		t.Fatalf("expected fast path to return backing slice unchanged, got len=%d", len(got))
	}

	merged, err := GroupBlockRemovedEvents([]BlockRemovedEvent{
		{BlockHashes: nil, GroupIdx: intPtr(0)},
		{BlockHashes: []uint64{2}, GroupIdx: intPtr(1)},
		{BlockHashes: []uint64{1}, GroupIdx: intPtr(0)},
		{BlockHashes: []uint64{3}, GroupIdx: intPtr(1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(merged) != 2 ||
		merged[0].GroupIdx == nil || *merged[0].GroupIdx != 0 || !slices.Equal(merged[0].BlockHashes, []uint64{1}) ||
		merged[1].GroupIdx == nil || *merged[1].GroupIdx != 1 || !slices.Equal(merged[1].BlockHashes, []uint64{2, 3}) {
		t.Fatalf("merged = %+v, want [g0:[1], g1:[2 3]]", merged)
	}

	if _, err := GroupBlockRemovedEvents([]BlockRemovedEvent{
		{BlockHashes: nil, GroupIdx: intPtr(0)},
		{BlockHashes: []uint64{1}, GroupIdx: intPtr(-1)},
	}); err == nil || !strings.Contains(err.Error(), "group_idx") {
		t.Fatalf("expected group_idx error after empty entry, got %v", err)
	}
}

func TestPublishBlockRemovedBatchRejectsNegativeGroupIdx(t *testing.T) {
	ctx := context.Background()
	rec := &recordingSocket{}
	publisher := &Publisher{socket: rec}
	cases := []struct {
		name      string
		modelName string
		batch     []BlockRemovedEvent
	}{
		{
			name:      "negative one",
			modelName: "test-model",
			batch:     []BlockRemovedEvent{{BlockHashes: []uint64{1}, GroupIdx: intPtr(-1)}},
		},
		{
			name:      "MinInt",
			modelName: "test-model",
			batch:     []BlockRemovedEvent{{BlockHashes: []uint64{1}, GroupIdx: intPtr(math.MinInt)}},
		},
		{
			name:      "negative mixed with valid group",
			modelName: "test-model",
			batch: []BlockRemovedEvent{
				{BlockHashes: []uint64{1}, GroupIdx: intPtr(0)},
				{BlockHashes: []uint64{2}, GroupIdx: intPtr(-3)},
			},
		},
		{
			name:      "negative with empty hashes",
			modelName: "test-model",
			batch:     []BlockRemovedEvent{{BlockHashes: nil, GroupIdx: intPtr(-2)}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := publisher.PublishBlockRemovedBatch(ctx, tc.modelName, tc.batch)
			if err == nil || !strings.Contains(err.Error(), "group_idx") {
				t.Fatalf("PublishBlockRemovedBatch() = %v, want group_idx error", err)
			}
			if got := len(rec.sent()); got != 0 {
				t.Fatalf("socket received %d messages after rejected publish, want 0", got)
			}
			if got := publisherSequence(publisher); got != 0 {
				t.Fatalf("sequence after rejected publish = %d, want 0", got)
			}
		})
	}

	if err := publisher.PublishBlockRemovedBatch(ctx, "test-model", []BlockRemovedEvent{{BlockHashes: []uint64{7}, GroupIdx: intPtr(0)}}); err != nil {
		t.Fatal(err)
	}
	sent := rec.sent()
	if len(sent) != 1 {
		t.Fatalf("socket received %d messages after valid publish, want 1", len(sent))
	}
	if got := publisherSequence(publisher); got != 1 {
		t.Fatalf("sequence after valid publish = %d, want 1", got)
	}
	assertBlockRemovedFrame(t, sent[0], "kv@SHARED_STORAGE@test-model", 1, []decodedBlockRemoved{
		{fieldCount: 4, blockHashes: []uint64{7}, medium: "SHARED_STORAGE", groupIdx: intPtr(0)},
	})
}

func TestPublishBlockRemovedBatchNoOpOnEmpty(t *testing.T) {
	ctx := context.Background()
	rec := &recordingSocket{}
	publisher := &Publisher{socket: rec}
	cases := []struct {
		name      string
		modelName string
		batch     []BlockRemovedEvent
	}{
		{name: "nil batch", modelName: "test-model", batch: nil},
		{name: "empty hashes", modelName: "test-model", batch: []BlockRemovedEvent{{BlockHashes: nil, GroupIdx: intPtr(0)}}},
		{name: "empty model name", modelName: "", batch: []BlockRemovedEvent{{BlockHashes: []uint64{1}, GroupIdx: intPtr(0)}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := publisher.PublishBlockRemovedBatch(ctx, tc.modelName, tc.batch); err != nil {
				t.Fatal(err)
			}
			if got := len(rec.sent()); got != 0 {
				t.Fatalf("socket received %d messages after no-op publish, want 0", got)
			}
			if got := publisherSequence(publisher); got != 0 {
				t.Fatalf("sequence after no-op publish = %d, want 0", got)
			}
		})
	}

	if err := publisher.PublishBlockRemovedBatch(ctx, "test-model", []BlockRemovedEvent{{BlockHashes: []uint64{7}}}); err != nil {
		t.Fatal(err)
	}
	sent := rec.sent()
	if len(sent) != 1 {
		t.Fatalf("socket received %d messages after valid publish, want 1", len(sent))
	}
	if got := publisherSequence(publisher); got != 1 {
		t.Fatalf("sequence after valid publish = %d, want 1", got)
	}
	assertBlockRemovedFrame(t, sent[0], "kv@SHARED_STORAGE@test-model", 1, []decodedBlockRemoved{
		{fieldCount: 3, blockHashes: []uint64{7}, medium: "SHARED_STORAGE"},
	})
}
