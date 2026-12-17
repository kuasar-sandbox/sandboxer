package live

import (
	"context"
	"sync"
	"sync/atomic"
)

// A workQueue has two byte-accounted priorities and round-robins streams within
// each priority. Work runs outside its lock. Responses go to one-slot futures,
// so a slow stream writer cannot occupy a worker or the connection read pump.
type workQueue struct {
	mu              sync.Mutex
	queues          [2][]*work
	last            [2]any
	foregroundBytes uint64
	wake            chan struct{}
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
}

type work struct {
	ctx       context.Context
	owner     any
	priority  uint8
	promotion *atomic.Uint32
	bytes     uint64
	run       func() Frame
	result    chan Frame
}

func newWorkQueue(ctx context.Context, workers int) *workQueue {
	ctx, cancel := context.WithCancel(ctx)
	q := &workQueue{ctx: ctx, cancel: cancel, wake: make(chan struct{})}
	for range workers {
		q.wg.Add(1)
		go q.worker(false)
	}
	// A non-preemptible background read cannot consume this demand slot.
	q.wg.Add(1)
	go q.worker(true)
	return q
}

func (q *workQueue) close() {
	q.cancel()
	q.mu.Lock()
	for i := range q.queues {
		for _, w := range q.queues[i] {
			w.result <- errorFrame(0, "CANCELLED")
		}
		q.queues[i] = nil
	}
	q.mu.Unlock()
	q.wg.Wait()
}

func (q *workQueue) submit(w *work) <-chan Frame {
	w.result = make(chan Frame, 1)
	q.mu.Lock()
	if q.ctx.Err() != nil {
		q.mu.Unlock()
		w.result <- errorFrame(0, "CANCELLED")
		return w.result
	}
	if w.promotion != nil {
		w.priority = uint8(w.promotion.Load())
	}
	q.queues[w.priority] = append(q.queues[w.priority], w)
	q.signal()
	q.mu.Unlock()
	return w.result
}

func (q *workQueue) promote(owner any) {
	q.mu.Lock()
	var remain []*work
	for _, w := range q.queues[1] {
		if w.owner == owner || w.promotion == owner {
			w.priority = 0
			q.queues[0] = append(q.queues[0], w)
		} else {
			remain = append(remain, w)
		}
	}
	q.queues[1] = remain
	q.signal()
	q.mu.Unlock()
}

func (q *workQueue) signal() { close(q.wake); q.wake = make(chan struct{}) }

func (q *workQueue) take(foregroundOnly bool) (*work, <-chan struct{}) {
	q.mu.Lock()
	defer q.mu.Unlock()
	priority := 0
	if !foregroundOnly && len(q.queues[0]) == 0 {
		priority = 1
	} else if !foregroundOnly && len(q.queues[1]) > 0 && q.foregroundBytes >= 8*q.queues[1][0].bytes {
		priority = 1
	}
	list := q.queues[priority]
	if len(list) == 0 {
		return nil, q.wake
	}
	i := 0
	for j, w := range list {
		if w.owner != q.last[priority] {
			i = j
			break
		}
	}
	w := list[i]
	copy(list[i:], list[i+1:])
	list[len(list)-1] = nil
	q.queues[priority] = list[:len(list)-1]
	q.last[priority] = w.owner
	if priority == 0 && len(q.queues[1]) > 0 {
		q.foregroundBytes += w.bytes
	} else if priority == 1 {
		q.foregroundBytes -= min(q.foregroundBytes, 8*w.bytes)
	} else {
		q.foregroundBytes = 0
	}
	return w, nil
}

func (q *workQueue) worker(foregroundOnly bool) {
	defer q.wg.Done()
	for {
		if q.ctx.Err() != nil {
			return
		}
		w, wake := q.take(foregroundOnly)
		if w == nil {
			select {
			case <-q.ctx.Done():
				return
			case <-wake:
			}
			continue
		}
		if w.ctx.Err() != nil {
			w.result <- errorFrame(0, "CANCELLED")
			continue
		}
		w.result <- w.run()
	}
}
