// Package cacheusers coordinates the evictor internal workers that use the
// filesystem cache.
package cacheusers

import (
	"context"
	"errors"
	"sync"
)

var ErrPaused = errors.New("cache users are paused")

// Gate prevents new cache operations while an exclusive reset is prepared.
// Pause waits until operations that already entered the gate have completed.
type Gate struct {
	mu      sync.Mutex
	changed chan struct{}
	paused  bool
	active  int
}

func NewGate() *Gate {
	return &Gate{changed: make(chan struct{})}
}

func (g *Gate) Enter(ctx context.Context) error {
	for {
		g.mu.Lock()
		if !g.paused {
			g.active++
			g.mu.Unlock()
			return nil
		}
		changed := g.changed
		g.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// TryEnter does not wait for a paused gate. It is used for queued work that
// must be discarded instead of being processed after a reset.
func (g *Gate) TryEnter(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused {
		return ErrPaused
	}
	g.active++
	return nil
}

func (g *Gate) Leave() {
	g.mu.Lock()
	if g.active > 0 {
		g.active--
	}
	if g.active == 0 {
		g.notifyLocked()
	}
	g.mu.Unlock()
}

func (g *Gate) Pause() {
	g.mu.Lock()
	g.paused = true
	g.notifyLocked()
	g.mu.Unlock()
}

func (g *Gate) Wait(ctx context.Context) error {
	g.mu.Lock()
	for g.active > 0 {
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
		g.mu.Lock()
	}
	g.mu.Unlock()
	return nil
}

func (g *Gate) Paused() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.paused
}

func (g *Gate) notifyLocked() {
	close(g.changed)
	g.changed = make(chan struct{})
}
