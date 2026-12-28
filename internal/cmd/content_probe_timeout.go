package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/3leaps/gonimbus/pkg/provider"
)

// wrapContentProbeReadTimeout wraps prov with a per-request idle-progress
// watchdog when timeout > 0, preserving the exact optional capability
// interfaces (ObjectGetter and ObjectRanger) supported by prov.
func wrapContentProbeReadTimeout(prov contentProbeProvider, timeout time.Duration) contentProbeProvider {
	if prov == nil || timeout <= 0 {
		return prov
	}
	base := &idleTimeoutProbeProvider{
		contentProbeProvider: prov,
		timeout:              timeout,
	}
	getter, hasGet := prov.(provider.ObjectGetter)
	ranger, hasRange := prov.(provider.ObjectRanger)
	switch {
	case hasGet && hasRange:
		return &idleTimeoutGetterRangerProvider{
			idleTimeoutProbeProvider: base,
			getter:                   getter,
			ranger:                   ranger,
		}
	case hasGet:
		return &idleTimeoutGetterProvider{
			idleTimeoutProbeProvider: base,
			getter:                   getter,
		}
	case hasRange:
		return &idleTimeoutRangerProvider{
			idleTimeoutProbeProvider: base,
			ranger:                   ranger,
		}
	default:
		return base
	}
}

type idleTimeoutProbeProvider struct {
	contentProbeProvider
	timeout time.Duration
}

func (p *idleTimeoutProbeProvider) Head(parentCtx context.Context, key string) (*provider.ObjectMeta, error) {
	reqCtx, cancel := context.WithCancel(parentCtx)
	var timedOut atomic.Bool
	timer := time.AfterFunc(p.timeout, func() {
		timedOut.Store(true)
		cancel()
	})
	meta, err := p.contentProbeProvider.Head(reqCtx, key)
	timer.Stop()
	cancel()
	if err != nil && timedOut.Load() && parentCtx.Err() == nil {
		return meta, fmt.Errorf("content probe head idle timeout after %s: %w", p.timeout, context.DeadlineExceeded)
	}
	return meta, err
}

func (p *idleTimeoutProbeProvider) openStreamWithWatchdog(
	parentCtx context.Context,
	openFn func(ctx context.Context) (io.ReadCloser, int64, error),
) (io.ReadCloser, int64, error) {
	reqCtx, cancel := context.WithCancel(parentCtx)
	w := newIdleReadWatchdog(parentCtx, cancel, p.timeout)
	body, size, err := openFn(reqCtx)
	if err != nil {
		w.stopAndCancel()
		return nil, size, w.normalizeErr(err)
	}
	return &idleTimeoutReadCloser{
		body:     body,
		watchdog: w,
	}, size, nil
}

type idleTimeoutGetterProvider struct {
	*idleTimeoutProbeProvider
	getter provider.ObjectGetter
}

func (p *idleTimeoutGetterProvider) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	return p.openStreamWithWatchdog(ctx, func(reqCtx context.Context) (io.ReadCloser, int64, error) {
		return p.getter.GetObject(reqCtx, key)
	})
}

type idleTimeoutRangerProvider struct {
	*idleTimeoutProbeProvider
	ranger provider.ObjectRanger
}

func (p *idleTimeoutRangerProvider) GetRange(ctx context.Context, key string, start, end int64) (io.ReadCloser, int64, error) {
	return p.openStreamWithWatchdog(ctx, func(reqCtx context.Context) (io.ReadCloser, int64, error) {
		return p.ranger.GetRange(reqCtx, key, start, end)
	})
}

type idleTimeoutGetterRangerProvider struct {
	*idleTimeoutProbeProvider
	getter provider.ObjectGetter
	ranger provider.ObjectRanger
}

func (p *idleTimeoutGetterRangerProvider) GetObject(ctx context.Context, key string) (io.ReadCloser, int64, error) {
	return p.openStreamWithWatchdog(ctx, func(reqCtx context.Context) (io.ReadCloser, int64, error) {
		return p.getter.GetObject(reqCtx, key)
	})
}

func (p *idleTimeoutGetterRangerProvider) GetRange(ctx context.Context, key string, start, end int64) (io.ReadCloser, int64, error) {
	return p.openStreamWithWatchdog(ctx, func(reqCtx context.Context) (io.ReadCloser, int64, error) {
		return p.ranger.GetRange(reqCtx, key, start, end)
	})
}

// idleReadWatchdog tracks forward byte progress for a single opened object
// stream. It stays armed from request open through the first delivered body
// byte (so HTTP headers without body bytes do not reset the first-byte budget),
// resets on each n > 0 read, disarms its timer cleanly on EOF without early
// context cancellation (preserving HTTP/1.1 keep-alive reuse when body.Close
// drains), and cancels the per-request context only on idle expiry or after
// body.Close completes.
type idleReadWatchdog struct {
	parentCtx context.Context
	cancel    context.CancelFunc
	timeout   time.Duration
	timedOut  atomic.Bool

	mu       sync.Mutex
	timer    *time.Timer
	deadline time.Time
	disarmed bool
}

func newIdleReadWatchdog(parentCtx context.Context, cancel context.CancelFunc, timeout time.Duration) *idleReadWatchdog {
	w := &idleReadWatchdog{
		parentCtx: parentCtx,
		cancel:    cancel,
		timeout:   timeout,
	}
	w.mu.Lock()
	w.deadline = time.Now().Add(timeout)
	w.timer = time.AfterFunc(timeout, w.onExpire)
	w.mu.Unlock()
	return w
}

func (w *idleReadWatchdog) onExpire() {
	w.mu.Lock()
	if w.disarmed {
		w.mu.Unlock()
		return
	}
	if rem := time.Until(w.deadline); rem > 0 {
		w.timer.Reset(rem)
		w.mu.Unlock()
		return
	}
	w.disarmed = true
	w.timedOut.Store(true)
	w.mu.Unlock()
	w.cancel()
}

func (w *idleReadWatchdog) touch() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.disarmed || w.timedOut.Load() {
		return
	}
	w.deadline = time.Now().Add(w.timeout)
	w.timer.Reset(w.timeout)
}

func (w *idleReadWatchdog) disarmTimerOnly() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.disarmed = true
	if w.timer != nil {
		w.timer.Stop()
	}
}

func (w *idleReadWatchdog) stopAndCancel() {
	w.disarmTimerOnly()
	w.cancel()
}

func (w *idleReadWatchdog) normalizeErr(err error) error {
	if err == nil {
		return nil
	}
	if w.timedOut.Load() && w.parentCtx.Err() == nil {
		return fmt.Errorf("content probe read idle timeout after %s: %w", w.timeout, context.DeadlineExceeded)
	}
	return err
}

type idleTimeoutReadCloser struct {
	body     io.ReadCloser
	watchdog *idleReadWatchdog
}

func (r *idleTimeoutReadCloser) Read(p []byte) (int, error) {
	n, err := r.body.Read(p)
	if n > 0 {
		r.watchdog.touch()
	}
	if errors.Is(err, io.EOF) {
		r.watchdog.disarmTimerOnly()
		return n, io.EOF
	}
	if err != nil {
		err = r.watchdog.normalizeErr(err)
		if r.watchdog.timedOut.Load() {
			r.watchdog.stopAndCancel()
		}
		return n, err
	}
	return n, nil
}

func (r *idleTimeoutReadCloser) Close() error {
	err := r.body.Close()
	r.watchdog.stopAndCancel()
	return err
}
