package events

import (
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"sync"
	"time"

	zmq4 "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	sendHighWaterMark = 100000

	// closeDrainDelay is how long Close lets a recent event leave the queue.
	closeDrainDelay = 500 * time.Millisecond
)

type Publisher struct {
	socket      zmq4.Socket
	sequence    uint64
	lastPublish time.Time
	mutex       sync.Mutex
}

func NewPublisher(ctx context.Context, endpoint string) (*Publisher, error) {
	socket := zmq4.NewPub(ctx)
	if err := socket.SetOption(zmq4.OptionHWM, sendHighWaterMark); err != nil {
		_ = socket.Close()
		return nil, fmt.Errorf("set ZMQ send high-water mark: %w", err)
	}
	if err := socket.Listen(endpoint); err != nil {
		_ = socket.Close()
		return nil, fmt.Errorf("listen on ZMQ endpoint %q: %w", endpoint, err)
	}
	return &Publisher{socket: socket}, nil
}

// BlockRemovedEvent represents removed block hashes for one optional KV-cache
// group. A nil GroupIdx omits the group_idx wire field (legacy 3-element array);
// a non-nil GroupIdx (including 0) emits a 4-element array with *GroupIdx.
type BlockRemovedEvent struct {
	BlockHashes []uint64
	GroupIdx    *int
}

type groupKey struct {
	hasGroup bool
	groupIdx int
}

func compareGroupKeys(a, b groupKey) int {
	if a.hasGroup != b.hasGroup {
		if !a.hasGroup {
			return -1
		}
		return 1
	}
	return cmp.Compare(a.groupIdx, b.groupIdx)
}

func encodeBlockRemovedEvent(event BlockRemovedEvent) (msgpack.RawMessage, error) {
	if event.GroupIdx == nil {
		return msgpack.Marshal([]any{"BlockRemoved", event.BlockHashes, "SHARED_STORAGE"})
	}
	return msgpack.Marshal([]any{"BlockRemoved", event.BlockHashes, "SHARED_STORAGE", *event.GroupIdx})
}

func groupKeyForEvent(item BlockRemovedEvent) groupKey {
	if item.GroupIdx == nil {
		return groupKey{}
	}
	return groupKey{hasGroup: true, groupIdx: *item.GroupIdx}
}

// GroupBlockRemovedEvents validates that every GroupIdx is non-negative,
// merges non-empty BlockHashes by optional GroupIdx without conflating nil
// with 0, and returns a deterministically ordered slice (groupless first, then
// ascending GroupIdx) with independent GroupIdx pointers. When batch is
// already canonically grouped with non-empty hashes, it is returned without
// allocating a map or sorting.
func GroupBlockRemovedEvents(batch []BlockRemovedEvent) ([]BlockRemovedEvent, error) {
	if len(batch) == 0 {
		return nil, nil
	}
	alreadyGrouped := true
	var prevKey groupKey
	for i, item := range batch {
		if item.GroupIdx != nil && *item.GroupIdx < 0 {
			return nil, fmt.Errorf("invalid BlockRemoved group_idx %d: must be non-negative", *item.GroupIdx)
		}
		if len(item.BlockHashes) == 0 {
			alreadyGrouped = false
			continue
		}
		key := groupKeyForEvent(item)
		if i > 0 && alreadyGrouped && compareGroupKeys(prevKey, key) >= 0 {
			alreadyGrouped = false
		}
		prevKey = key
	}
	if alreadyGrouped {
		return batch, nil
	}

	grouped := make(map[groupKey][]uint64, len(batch))
	for _, item := range batch {
		if len(item.BlockHashes) == 0 {
			continue
		}
		key := groupKeyForEvent(item)
		grouped[key] = append(grouped[key], item.BlockHashes...)
	}
	if len(grouped) == 0 {
		return nil, nil
	}

	keys := make([]groupKey, 0, len(grouped))
	for key := range grouped {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, compareGroupKeys)

	result := make([]BlockRemovedEvent, 0, len(keys))
	for _, key := range keys {
		var groupIdx *int
		if key.hasGroup {
			idx := key.groupIdx
			groupIdx = &idx
		}
		result = append(result, BlockRemovedEvent{
			BlockHashes: grouped[key],
			GroupIdx:    groupIdx,
		})
	}
	return result, nil
}

// PublishBlockRemovedBatch validates, groups, and emits one deterministic
// EventBatch message for modelName. Events with GroupIdx == nil encode as a
// 3-element msgpack array; events with GroupIdx != nil (including 0) encode as
// a 4-element array with *GroupIdx.
func (p *Publisher) PublishBlockRemovedBatch(ctx context.Context, modelName string, batch []BlockRemovedEvent) error {
	grouped, err := GroupBlockRemovedEvents(batch)
	if err != nil {
		return err
	}
	if modelName == "" || len(grouped) == 0 {
		return nil
	}

	rawEvents := make([]msgpack.RawMessage, 0, len(grouped))
	for _, event := range grouped {
		encoded, err := encodeBlockRemovedEvent(event)
		if err != nil {
			return fmt.Errorf("encode BlockRemoved event: %w", err)
		}
		rawEvents = append(rawEvents, encoded)
	}
	payload, err := msgpack.Marshal([]any{float64(time.Now().UnixNano()) / 1e9, rawEvents, nil})
	if err != nil {
		return fmt.Errorf("encode BlockRemoved batch: %w", err)
	}

	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.socket == nil {
		return nil
	}
	p.sequence++
	sequence := make([]byte, binary.Size(uint64(0)))
	binary.BigEndian.PutUint64(sequence, p.sequence)
	topic := "kv@SHARED_STORAGE@" + modelName

	err = p.socket.Send(zmq4.NewMsgFrom([]byte(topic), sequence, payload))
	p.lastPublish = time.Now()
	return err
}

// Close shuts the socket down. If an event was published less than
// closeDrainDelay ago, it first waits out the rest of that time.
//
// Send only queues the event. The socket sends it later from a background
// goroutine, and closing the socket drops anything still queued. The ZMQ
// library has no flush call, so this wait is a best-effort way to let the
// final BlockRemoved events leave before shutdown.
func (p *Publisher) Close() error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if p.socket == nil {
		return nil
	}
	if wait := closeDrainDelay - time.Since(p.lastPublish); wait > 0 {
		time.Sleep(wait)
	}
	socket := p.socket
	p.socket = nil
	return socket.Close()
}
