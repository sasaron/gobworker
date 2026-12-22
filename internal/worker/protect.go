package worker

import (
	"context"
	"sync"
	"time"
)

// protection is shared by the workers. Each running job that asks for protection holds a deadline,
// its start plus Spec.Protect, and the process stays protected until the latest of them.
type protection[M Message] struct {
	mu    sync.Mutex
	holds map[*jobRun[M]]time.Time
	// until is the end of the protection last set, zero when unprotected. It stays set when
	// unprotecting failed, so a worker unprotects again before its next receive.
	until time.Time
	// unsure means the last call failed. It may have taken effect, so until can't be trusted.
	unsure bool
}

// protect adds jr's deadline on its first call and protects up to the latest deadline of the running
// jobs, calling the protector only when that goes past the current protection. When refused, the
// jobs run unprotected and the next heartbeat retries.
func (l *Loop[M]) protect(ctx context.Context, jr *jobRun[M]) {
	if jr.spec.Protect == 0 || l.protector == nil {
		return
	}
	p := &l.protection
	// The protector is called under the lock so that its state follows the order of the changes.
	p.mu.Lock()
	defer p.mu.Unlock()
	now := l.now()
	if _, ok := p.holds[jr]; !ok {
		if jr.protectUntil.IsZero() {
			jr.protectUntil = now.Add(jr.spec.Protect)
		}
		p.holds[jr] = jr.protectUntil
	}
	var target time.Time
	for _, t := range p.holds {
		if t.After(target) {
			target = t
		}
	}
	if !target.After(now) || (!p.unsure && !target.After(p.until)) {
		return
	}
	// The handler's context, which this is, has no deadline.
	pctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	defer cancel()
	if err := l.protector.Protect(pctx, target.Sub(now)); err != nil {
		jr.d.logger.WarnContext(ctx, "can't set task protection; running unprotected", "error", err)
		p.unsure = true
		return
	}
	p.until, p.unsure = target, false
}

// release drops jr's deadline and unprotects when no running job holds one.
func (l *Loop[M]) release(ctx context.Context, jr *jobRun[M]) {
	p := &l.protection
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.holds[jr]; !ok {
		return
	}
	delete(p.holds, jr)
	l.unprotectLocked(ctx)
}

// unprotect retries a failed unprotect once no job holds protection.
func (l *Loop[M]) unprotect(ctx context.Context) {
	p := &l.protection
	p.mu.Lock()
	defer p.mu.Unlock()
	l.unprotectLocked(ctx)
}

func (l *Loop[M]) unprotectLocked(ctx context.Context) {
	p := &l.protection
	if len(p.holds) > 0 || (p.until.IsZero() && !p.unsure) {
		return
	}
	uctx, cancel := context.WithTimeout(ctx, l.opts.CallTimeout)
	defer cancel()
	if err := l.protector.Unprotect(uctx); err != nil {
		// With no protection known to be set, one try is enough: a role that may do neither would
		// fail before every receive.
		p.unsure = !p.until.IsZero()
		if p.unsure {
			l.logger.WarnContext(ctx, "can't remove task protection; retrying later", "error", err)
		} else {
			l.logger.WarnContext(ctx, "can't remove task protection", "error", err)
		}
		return
	}
	p.until, p.unsure = time.Time{}, false
}
