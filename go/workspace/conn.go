package workspace

import (
	"context"
	"errors"
	"log"
	"sync"
	"time"

	corebus "github.com/niq-run/niq/core/itfs/bus"
	"github.com/niq-run/niq/core/itfs/event"
	"github.com/niq-run/niq/core/runtime/transport/httptrans"
)

// Conn is a reconnecting remote worker channel for a niq gateway bus.
//
// It implements corebus.WorkerSideChannel so an ordinary Go worker (such as
// core/workers/workspace) can be built against it without knowing the bus is
// remote. The first connection is established synchronously by Start; after
// that, a dropped SSE stream is retried with exponential backoff while the
// same events channel stays open for the worker's read loop.
//
// The credential is a bus token minted by the gateway for this worker's
// identity. Every reconnect re-presents it; the bus is the authority on what
// the identity may publish and receive.
// ConnStatus is a snapshot of the transport state for status/UIs.
type ConnStatus struct {
	Connected     bool
	LastConnected time.Time
	LastError     string
	Reconnects    int
}

type Conn struct {
	busURL     string
	workerID   string
	credential string

	events chan event.Event

	mu          sync.RWMutex
	active      *httptrans.WorkerSide
	onReconnect func()
	onStatus    func(ConnStatus)
	status      ConnStatus
	runCancel   context.CancelFunc
	done        chan struct{}
	started     bool
}

// NewConn returns a remote connection for the given bus URL and identity.
// Start dials it; Close tears it down.
func NewConn(busURL, workerID, credential string) *Conn {
	return &Conn{
		busURL:     busURL,
		workerID:   workerID,
		credential: credential,
		events:     make(chan event.Event, 128),
	}
}

// SetOnReconnect installs a callback invoked after a dropped stream has been
// re-established (not for the initial connection). The worker uses it to
// re-announce presence so peers discover it again.
func (c *Conn) SetOnReconnect(fn func()) {
	c.mu.Lock()
	c.onReconnect = fn
	c.mu.Unlock()
}

// SetOnStatus installs a callback for every transport state transition. It is
// invoked without the Conn lock held, so it may do file I/O (the daemon writes
// runtime.json from here).
func (c *Conn) SetOnStatus(fn func(ConnStatus)) {
	c.mu.Lock()
	c.onStatus = fn
	c.mu.Unlock()
}

// Status returns the current transport state.
func (c *Conn) Status() ConnStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.status
}

func (c *Conn) emitStatus() {
	c.mu.RLock()
	fn := c.onStatus
	st := c.status
	c.mu.RUnlock()
	if fn != nil {
		fn(st)
	}
}

func (c *Conn) setConnected(connected bool, errText string, reconnected bool) {
	c.mu.Lock()
	c.status.Connected = connected
	if connected {
		c.status.LastConnected = time.Now()
		c.status.LastError = ""
		if reconnected {
			c.status.Reconnects++
		}
	} else if errText != "" {
		c.status.LastError = errText
	}
	c.mu.Unlock()
	c.emitStatus()
}

// ID implements corebus.WorkerSideChannel.
func (c *Conn) ID() string { return c.workerID }

// Start opens the first SSE connection synchronously (so a bad URL or
// credential fails fast), then keeps the connection alive in the background.
func (c *Conn) Start(ctx context.Context) error {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return errors.New("workspaceworker: connection already started")
	}
	c.mu.Unlock()

	runCtx, cancel := context.WithCancel(ctx)
	ws, ch, err := c.dial(runCtx)
	if err != nil {
		cancel()
		return err
	}

	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		cancel()
		_ = ws.Close()
		return errors.New("workspaceworker: connection already started")
	}
	c.started = true
	c.runCancel = cancel
	c.active = ws
	c.status.Connected = true
	c.status.LastConnected = time.Now()
	c.status.LastError = ""
	c.done = make(chan struct{})
	c.mu.Unlock()

	c.emitStatus()
	go c.pump(runCtx, ws, ch)
	return nil
}

func (c *Conn) dial(ctx context.Context) (*httptrans.WorkerSide, <-chan event.Event, error) {
	ws := httptrans.NewWorkerSide(c.busURL, c.workerID, c.credential)
	if err := ws.Connect(ctx, c.busURL); err != nil {
		return nil, nil, err
	}
	ch, err := ws.Receive(ctx)
	if err != nil {
		_ = ws.Close()
		return nil, nil, err
	}
	return ws, ch, nil
}

// pump forwards events from the active transport into the stable events
// channel and reconnects when a stream ends.
func (c *Conn) pump(runCtx context.Context, ws *httptrans.WorkerSide, ch <-chan event.Event) {
	defer close(c.done)
	defer close(c.events)

	for {
		// Forward this connection's events.
		streamEnded := false
		for !streamEnded {
			select {
			case evt, ok := <-ch:
				if !ok {
					streamEnded = true
					break
				}
				select {
				case c.events <- evt:
				case <-runCtx.Done():
					c.detach(ws)
					return
				}
			case <-runCtx.Done():
				c.detach(ws)
				return
			}
		}

		c.detach(ws)
		if runCtx.Err() != nil {
			return
		}
		c.setConnected(false, "bus stream closed", false)

		// Reconnect with backoff: 1s, 2s, ... capped at 30s.
		delay := time.Second
		const maxDelay = 30 * time.Second
		for {
			log.Printf("[workspaceworker] %s: bus stream closed; reconnecting in %s", c.workerID, delay)
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-runCtx.Done():
				timer.Stop()
				return
			}
			next, nextCh, err := c.dial(runCtx)
			if err != nil {
				log.Printf("[workspaceworker] %s: reconnect failed: %v", c.workerID, err)
				c.setConnected(false, err.Error(), false)
				delay *= 2
				if delay > maxDelay {
					delay = maxDelay
				}
				continue
			}

			c.mu.Lock()
			c.active = next
			fn := c.onReconnect
			c.mu.Unlock()
			log.Printf("[workspaceworker] %s: reconnected to %s", c.workerID, c.busURL)
			c.setConnected(true, "", true)
			if fn != nil {
				fn()
			}
			ws, ch = next, nextCh
			break
		}
	}
}

// detach clears the active connection and closes it. It takes the write lock
// so it cannot race an in-flight Send/Broadcast holding the read lock.
func (c *Conn) detach(ws *httptrans.WorkerSide) {
	c.mu.Lock()
	if c.active == ws {
		c.active = nil
	}
	if ws != nil {
		_ = ws.Close()
	}
	c.mu.Unlock()
}

// Send implements corebus.WorkerSideChannel.
func (c *Conn) Send(ctx context.Context, evt event.Event, targets ...string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.active == nil {
		return errors.New("workspaceworker: not connected to the bus")
	}
	return c.active.Send(ctx, evt, targets...)
}

// Broadcast implements corebus.WorkerSideChannel.
func (c *Conn) Broadcast(ctx context.Context, evt event.Event) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.active == nil {
		return errors.New("workspaceworker: not connected to the bus")
	}
	return c.active.Broadcast(ctx, evt)
}

// Receive implements corebus.WorkerSideChannel. The returned channel is stable
// for the lifetime of the connection across reconnects.
func (c *Conn) Receive(context.Context) (<-chan event.Event, error) {
	return c.events, nil
}

// Close stops the connection loop and waits for it to release the stream.
func (c *Conn) Close() error {
	c.mu.Lock()
	cancel := c.runCancel
	done := c.done
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	return nil
}

// Compile-time check.
var _ corebus.WorkerSideChannel = (*Conn)(nil)
