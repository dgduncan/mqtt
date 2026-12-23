// SPDX-License-Identifier: MIT

package cluster

import (
	"sync"

	mqtt "github.com/upperz-llc/mqtt/v3"
)

// tenantQueue preserves order within each scope and drains active scopes
// round-robin. One noisy tenant cannot consume a peer's entire queue. Keep
// space for route changes and retained updates even under publish pressure.
type tenantQueue struct {
	mu        sync.Mutex
	limit     int
	maxBytes  int
	count     int
	bytes     int
	byScope   map[mqtt.NamespaceScope]*frameQueue
	order     []mqtt.NamespaceScope
	available chan struct{}
	space     chan struct{}
}

type frameQueue struct {
	frames [][]byte
	bytes  int
}

func newTenantQueue(limit, maxBytes int) *tenantQueue {
	return &tenantQueue{
		limit: limit, maxBytes: maxBytes, byScope: make(map[mqtt.NamespaceScope]*frameQueue),
		available: make(chan struct{}, 1), space: make(chan struct{}),
	}
}

func (q *tenantQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.count
}

func (q *tenantQueue) push(frame []byte) (bool, <-chan struct{}) {
	if len(frame) <= frameHeaderSize || frame[0] != frameTenant {
		return false, nil
	}
	scope, body, err := readScope(frame[frameHeaderSize:])
	if err != nil || len(body) == 0 {
		return false, nil
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	limit, budget := q.limit, q.maxBytes
	if body[0] == framePublish {
		limit -= limit / 8
		budget -= budget / 8
	}
	if len(frame) > budget {
		return false, nil
	}
	if q.count >= limit || q.bytes+len(frame) > budget {
		return false, q.space
	}
	queue := q.byScope[scope]
	if queue != nil && (len(queue.frames) >= max(1, limit/2) || queue.bytes+len(frame) > budget/2) {
		return false, q.space
	}
	if queue == nil {
		queue = new(frameQueue)
		q.byScope[scope] = queue
		q.order = append(q.order, scope)
	}
	queue.frames = append(queue.frames, frame)
	queue.bytes += len(frame)
	q.count++
	q.bytes += len(frame)
	select {
	case q.available <- struct{}{}:
	default:
	}
	return true, nil
}

func (q *tenantQueue) take() [][]byte {
	q.mu.Lock()
	defer q.mu.Unlock()
	frames := make([][]byte, 0, min(q.count, maxWriteBatch))
	for len(q.order) > 0 && len(frames) < maxWriteBatch {
		s := q.order[0]
		q.order = q.order[1:]
		queue := q.byScope[s]
		f := queue.frames[0]
		queue.frames[0] = nil
		queue.frames = queue.frames[1:]
		queue.bytes -= len(f)
		q.bytes -= len(f)
		q.count--
		frames = append(frames, f)
		if len(queue.frames) > 0 {
			q.order = append(q.order, s)
		} else {
			delete(q.byScope, s)
		}
	}
	if q.count > 0 {
		select {
		case q.available <- struct{}{}:
		default:
		}
	}
	if len(frames) > 0 {
		close(q.space)
		q.space = make(chan struct{})
	}
	return frames
}
