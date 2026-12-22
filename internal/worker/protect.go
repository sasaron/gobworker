package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/sasaron/gobworker/internal/job"
)

// protection is shared by the workers. Each running job that asks for protection holds a deadline,
// its start plus Spec.Protect, and the process stays protected until the latest of them.
//
//declscope:shared
type protection struct {
	// protector may be nil: then nothing is protected.
	//
	//declscope:private
	protector job.Protector
	//declscope:private
	now func() time.Time
	//declscope:private
	timeout time.Duration
	//declscope:private
	logger *slog.Logger

	//declscope:private
	mu sync.Mutex
	//declscope:private
	holds map[*hold]bool
	// until is the end of the protection last set, zero when unprotected. It stays set when
	// unprotecting failed, so a worker unprotects again before its next receive.
	//
	//declscope:private
	until time.Time
	// unsure means the last call failed. It may have taken effect, so until can't be trusted.
	//
	//declscope:private
	unsure bool
}

// hold is one running job's claim on the protection.
//
//declscope:shared
type hold struct {
	// length is Spec.Protect.
	//
	//declscope:private
	length time.Duration
	// until is the start of the job plus length.
	//
	//declscope:private
	until time.Time
	//declscope:private
	logger *slog.Logger
}

//declscope:shared
func newHold(length time.Duration, logger *slog.Logger) *hold {
	return &hold{length: length, logger: logger}
}

//declscope:shared
func newProtection(p job.Protector, now func() time.Time, timeout time.Duration, logger *slog.Logger) *protection {
	return &protection{protector: p, now: now, timeout: timeout, logger: logger, holds: map[*hold]bool{}}
}

// protect adds h's deadline on its first call and protects up to the latest deadline of the running
// jobs, calling the protector only when that goes past the current protection. When refused, the
// jobs run unprotected and the next heartbeat retries.
//
//declscope:shared
func (p *protection) protect(ctx context.Context, h *hold) {
	if h.length == 0 || p.protector == nil {
		return
	}
	// The protector is called under the lock so that its state follows the order of the changes.
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	if h.until.IsZero() {
		h.until = now.Add(h.length)
	}
	p.holds[h] = true
	var target time.Time
	for o := range p.holds {
		if o.until.After(target) {
			target = o.until
		}
	}
	if !target.After(now) || (!p.unsure && !target.After(p.until)) {
		return
	}
	// The handler's context, which this is, has no deadline.
	pctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	if err := p.protector.Protect(pctx, target.Sub(now)); err != nil {
		h.logger.WarnContext(ctx, "can't set task protection; running unprotected", "error", err)
		p.unsure = true
		return
	}
	p.until, p.unsure = target, false
}

// release drops h's deadline and unprotects when no running job holds one.
//
//declscope:shared
func (p *protection) release(ctx context.Context, h *hold) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.holds[h] {
		return
	}
	delete(p.holds, h)
	p.unprotectLocked(ctx)
}

// unprotect retries a failed unprotect once no job holds protection.
//
//declscope:shared
func (p *protection) unprotect(ctx context.Context) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.unprotectLocked(ctx)
}

func (p *protection) unprotectLocked(ctx context.Context) {
	if len(p.holds) > 0 || (p.until.IsZero() && !p.unsure) {
		return
	}
	uctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	if err := p.protector.Unprotect(uctx); err != nil {
		// With no protection known to be set, one try is enough: a role that may do neither would
		// fail before every receive.
		p.unsure = !p.until.IsZero()
		if p.unsure {
			p.logger.WarnContext(ctx, "can't remove task protection; retrying later", "error", err)
		} else {
			p.logger.WarnContext(ctx, "can't remove task protection", "error", err)
		}
		return
	}
	p.until, p.unsure = time.Time{}, false
}
