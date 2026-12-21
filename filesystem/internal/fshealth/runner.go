// Package fshealth probes the mounted filesystem used by the cache tier.
package fshealth

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"
)

const (
	defaultProbeInterval = 30 * time.Second
	defaultProbeTimeout  = 5 * time.Second
	// recoverySuccessThreshold is the number of consecutive successful probes
	// required before a degraded filesystem is reported as functional again.
	recoverySuccessThreshold = 3

	stateFunctional = "functional"
	stateDegraded   = "degraded"
	stateRecovering = "recovering"
)

var probePayload = []byte("llm-d filesystem health probe")

// Publisher sends the current filesystem health state to the router.
type Publisher interface {
	PublishFSHealth(
		ctx context.Context, podIdentifier, state, pvcNamespace, pvcName string,
	) error
}

// Runner runs one filesystem probe at a time. A probe that blocks past the
// timeout is reported as degraded while the probe goroutine remains blocked;
// no new probe starts until that probe returns.
type Runner struct {
	podIdentifier            string
	pvcNamespace             string
	pvcName                  string
	probe                    func() error
	publisher                Publisher
	logger                   *slog.Logger
	interval                 time.Duration
	timeout                  time.Duration
	degradedHandler          func()
	recoveryCleanup          func(context.Context)
	degraded                 bool
	consecutiveHealthyProbes int
}

func NewRunner(
	podIdentifier, pvcNamespace, pvcName, cachePath string,
	publisher Publisher,
	logger *slog.Logger,
	interval, timeout time.Duration,
) *Runner {
	if interval <= 0 {
		interval = defaultProbeInterval
	}
	if timeout <= 0 {
		timeout = defaultProbeTimeout
	}
	return &Runner{
		podIdentifier: podIdentifier,
		pvcNamespace:  pvcNamespace,
		pvcName:       pvcName,
		probe:         func() error { return probeCachePath(cachePath) },
		publisher:     publisher,
		logger:        logger,
		interval:      interval,
		timeout:       timeout,
	}
}

// SetDegradedHandler installs the action that pauses local cache users when
// the filesystem becomes degraded.
func (r *Runner) SetDegradedHandler(handler func()) {
	r.degradedHandler = handler
}

// SetRecoveryCleanup installs the action that starts cleanup after the
// filesystem has recovered. Cleanup runs independently of the functional
// health event.
func (r *Runner) SetRecoveryCleanup(cleanup func(context.Context)) {
	r.recoveryCleanup = cleanup
}

func (r *Runner) Run(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return nil
		}
		r.probeOnce(ctx)
		if !r.wait(ctx, r.interval) {
			return nil
		}
	}
}

func (r *Runner) probeOnce(ctx context.Context) {
	result := make(chan error, 1)
	go func() {
		result <- r.probe()
	}()

	timeout := time.NewTimer(r.timeout)
	defer timeout.Stop()
	select {
	case err := <-result:
		r.publishResult(ctx, err)
		return
	case <-ctx.Done():
		return
	case <-timeout.C:
		r.markDegraded()
		r.consecutiveHealthyProbes = 0
		r.publish(ctx, stateDegraded)
	}

	heartbeat := time.NewTicker(r.interval)
	defer heartbeat.Stop()
	for {
		select {
		case err := <-result:
			r.publishResult(ctx, err)
			return
		case <-ctx.Done():
			return
		case <-heartbeat.C:
			r.markDegraded()
			r.consecutiveHealthyProbes = 0
			r.publish(ctx, stateDegraded)
		}
	}
}

func (r *Runner) publishResult(ctx context.Context, err error) {
	if err != nil {
		r.markDegraded()
		r.consecutiveHealthyProbes = 0
		r.logger.Warn("Filesystem health probe failed", slog.Any("error", err))
		r.publish(ctx, stateDegraded)
		return
	}
	recovered := false
	if r.degraded {
		r.consecutiveHealthyProbes++
		if r.consecutiveHealthyProbes < recoverySuccessThreshold {
			r.publish(ctx, stateRecovering)
			return
		}
		r.degraded = false
		r.consecutiveHealthyProbes = 0
		recovered = true
	}
	r.publish(ctx, stateFunctional)
	if recovered && r.recoveryCleanup != nil {
		r.recoveryCleanup(ctx)
	}
}

func (r *Runner) markDegraded() {
	if r.degraded {
		return
	}
	r.degraded = true
	if r.degradedHandler != nil {
		r.degradedHandler()
	}
}

func (r *Runner) publish(ctx context.Context, state string) {
	if r.publisher == nil {
		return
	}
	if err := r.publisher.PublishFSHealth(
		context.WithoutCancel(ctx),
		r.podIdentifier,
		state,
		r.pvcNamespace,
		r.pvcName,
	); err != nil {
		r.logger.Warn("Cannot publish filesystem health event",
			slog.String("state", state), slog.Any("error", err))
	}
}

func (r *Runner) wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func probeCachePath(cachePath string) error {
	if _, err := os.Stat(cachePath); err != nil {
		return fmt.Errorf("stat cache path: %w", err)
	}

	file, err := os.CreateTemp(cachePath, ".fs-health-probe-*.tmp")
	if err != nil {
		return fmt.Errorf("create probe file: %w", err)
	}
	path := file.Name()
	closed := false
	defer func() {
		if !closed {
			_ = file.Close()
		}
		_ = os.Remove(path)
	}()

	if _, err := file.Write(probePayload); err != nil {
		return fmt.Errorf("write probe file: %w", err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("sync probe file: %w", err)
	}
	if err := file.Close(); err != nil {
		closed = true
		return fmt.Errorf("close probe file: %w", err)
	}
	closed = true

	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read probe file: %w", err)
	}
	if !bytes.Equal(data, probePayload) {
		return fmt.Errorf("probe file contents changed: wrote %d bytes, read %d bytes", len(probePayload), len(data))
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove probe file: %w", err)
	}
	return nil
}
