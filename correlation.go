package paywire

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrDuplicate = errors.New("request ID is already pending")
	ErrCapacity  = errors.New("pending request capacity exceeded or invalid")
	ErrClosed    = errors.New("correlator is closed")
	ErrInvalidID = errors.New("request ID must be 1..256 bytes")
)

// Correlator matches out-of-order responses to a bounded set of pending IDs.
// IDs must be scoped by authenticated peer/tenant where isolation is required.
// Register owns a slot until Resolve, Cancel, Wait cancellation, or Close.
// It is not a durable payment idempotency or exactly-once processing store.
type Correlator[T any] struct {
	mu      sync.Mutex
	pending map[string]*Pending[T]
	limit   int
	closed  bool
}
type Pending[T any] struct {
	owner *Correlator[T]
	id    string
	done  chan struct{}
	value T
	err   error
}

func NewCorrelator[T any](capacity int) (*Correlator[T], error) {
	if capacity <= 0 {
		return nil, ErrCapacity
	}
	return &Correlator[T]{pending: make(map[string]*Pending[T]), limit: capacity}, nil
}
func (c *Correlator[T]) Register(id string) (*Pending[T], error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if len(id) == 0 || len(id) > 256 {
		return nil, ErrInvalidID
	}
	if _, ok := c.pending[id]; ok {
		return nil, ErrDuplicate
	}
	if len(c.pending) >= c.limit {
		return nil, ErrCapacity
	}
	p := &Pending[T]{owner: c, id: id, done: make(chan struct{})}
	c.pending[id] = p
	return p, nil
}
func (c *Correlator[T]) Resolve(id string, value T) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.pending[id]
	if !ok {
		return false
	}
	c.finishLocked(p, value, nil)
	return true
}
func (c *Correlator[T]) finishLocked(p *Pending[T], value T, err error) {
	delete(c.pending, p.id)
	p.value = value
	p.err = err
	close(p.done)
}
func (c *Correlator[T]) cancel(p *Pending[T], err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// The pointer comparison prevents a late cancellation from deleting a new
	// request which legitimately reused the same business/transport ID.
	if current := c.pending[p.id]; current == p {
		var zero T
		c.finishLocked(p, zero, err)
	}
}
func (c *Correlator[T]) Len() int { c.mu.Lock(); defer c.mu.Unlock(); return len(c.pending) }
func (c *Correlator[T]) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	for _, p := range c.pending {
		var zero T
		c.finishLocked(p, zero, ErrClosed)
	}
}

// Wait may be called again after completion; all callers observe the same
// immutable result. A canceled waiter cancels this registration for everyone.
func (p *Pending[T]) Wait(ctx context.Context) (T, error) {
	select {
	case <-p.done:
		return p.value, p.err
	case <-ctx.Done():
		p.owner.cancel(p, ctx.Err())
		<-p.done
		return p.value, p.err
	}
}
func (p *Pending[T]) Done() <-chan struct{} { return p.done }
func (p *Pending[T]) Cancel()               { p.owner.cancel(p, context.Canceled) }
