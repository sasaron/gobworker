package worker

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// Options are taken by Deps and dynamostore.New; build one value and pass it to both.
// Zero fields take the library defaults; negative durations and counts are rejected.
type Options struct {
	// Lease, Timeout, MaxErrors and Backoff apply to job kinds whose Spec leaves them zero.
	Lease     time.Duration
	Timeout   time.Duration
	MaxErrors int
	Backoff   []time.Duration
	// Retention is how long a terminal item is kept. Trigger refuses scheduled times older than this.
	Retention time.Duration
	// RetryWindow is how long after its scheduled time a failed daily run may be retried with --attempt.
	RetryWindow time.Duration
	// Heartbeat is how often the loop reads the item of a running job. It must be shorter than Lease.
	Heartbeat time.Duration
	// RedeliveryBase is the visibility of a message kept after a transient failure on its first receive.
	// It doubles with each receive, up to RedeliveryMax, and is jittered by 10% below that cap.
	RedeliveryBase time.Duration
	// RedeliveryMax caps that visibility. Run rejects one longer than the queue's MaxVisibility.
	RedeliveryMax time.Duration
	// ReceiveWait is how long one receive waits for a message. Zero takes the default, so a receive
	// always long-polls; sqsqueue rounds a wait under a second up to one. Run rejects one longer than
	// the queue's MaxReceiveWait.
	ReceiveWait time.Duration
	// ReceiveRetry is the wait before receiving again after a receive failed.
	ReceiveRetry time.Duration
	// CallTimeout bounds each store, queue and protector call the loop makes itself, the Finalize and
	// Finish of the scheduled-task handlers, each Dispatch of a unit, each OpenQueue call, and the calls
	// of Trigger and Rerun. A receive gets ReceiveWait plus CallTimeout. Calls a handler makes through Task use
	// the handler's context.
	CallTimeout time.Duration
	// Location must have a fixed offset: stores compare lease times as strings. Scheduled times, and the
	// times passed to RunCodec, are in it.
	Location *time.Location
	// TimeLayout formats the scheduled time in trigger messages and logs, and parses the time given to Trigger.
	TimeLayout string
	// Prefix starts the names of metrics and span attributes, as in "<Prefix>.worker.discarded".
	Prefix string
	// TriggerPrefix starts the kind of the job that runs a scheduled task, as in "schedule:<name>".
	TriggerPrefix string
	// Semconv also emits the OpenTelemetry messaging conventions, which rename the handle span.
	Semconv bool
}

// withDefaults fills zero fields with the library defaults.
func (o Options) withDefaults() Options { //nolint:cyclop // one independent check per field
	if o.Lease == 0 {
		o.Lease = DefaultLease
	}
	if o.Timeout == 0 {
		o.Timeout = DefaultTimeout
	}
	if o.MaxErrors == 0 {
		o.MaxErrors = DefaultMaxErrors
	}
	if len(o.Backoff) == 0 {
		o.Backoff = slices.Clone(DefaultBackoff)
	}
	if o.Retention == 0 {
		o.Retention = DefaultRetention
	}
	if o.RetryWindow == 0 {
		o.RetryWindow = DefaultRetryWindow
	}
	if o.Heartbeat == 0 {
		o.Heartbeat = DefaultHeartbeat
	}
	if o.RedeliveryBase == 0 {
		o.RedeliveryBase = DefaultRedeliveryBase
	}
	if o.RedeliveryMax == 0 {
		o.RedeliveryMax = DefaultRedeliveryMax
	}
	if o.ReceiveWait == 0 {
		o.ReceiveWait = DefaultReceiveWait
	}
	if o.ReceiveRetry == 0 {
		o.ReceiveRetry = DefaultReceiveRetry
	}
	if o.CallTimeout == 0 {
		o.CallTimeout = DefaultCallTimeout
	}
	if o.Location == nil {
		o.Location = time.UTC
	}
	if o.TimeLayout == "" {
		o.TimeLayout = DefaultTimeLayout
	}
	if o.Prefix == "" {
		o.Prefix = DefaultPrefix
	}
	if o.TriggerPrefix == "" {
		o.TriggerPrefix = DefaultTriggerPrefix
	}
	return o
}

// validate checks the options after defaults are applied.
func (o Options) validate() error {
	o = o.withDefaults()
	switch {
	case o.Lease < 0:
		return fmt.Errorf("gobworker: lease %v is negative", o.Lease)
	case o.Timeout < 0:
		return fmt.Errorf("gobworker: timeout %v is negative", o.Timeout)
	case o.Heartbeat < 0:
		return fmt.Errorf("gobworker: heartbeat %v is negative", o.Heartbeat)
	case o.Heartbeat >= o.Lease:
		return fmt.Errorf("gobworker: heartbeat %v is not shorter than lease %v", o.Heartbeat, o.Lease)
	case o.RedeliveryBase < 0:
		return fmt.Errorf("gobworker: redelivery base %v is negative", o.RedeliveryBase)
	case o.RedeliveryMax < o.RedeliveryBase:
		return fmt.Errorf("gobworker: redelivery max %v is shorter than redelivery base %v", o.RedeliveryMax, o.RedeliveryBase)
	case o.ReceiveWait < 0:
		return fmt.Errorf("gobworker: receive wait %v is negative", o.ReceiveWait)
	case o.ReceiveRetry < 0:
		return fmt.Errorf("gobworker: receive retry %v is negative", o.ReceiveRetry)
	case o.CallTimeout < 0:
		return fmt.Errorf("gobworker: call timeout %v is negative", o.CallTimeout)
	case o.MaxErrors < 0:
		return fmt.Errorf("gobworker: max errors %d is negative", o.MaxErrors)
	case o.Retention < 0:
		return fmt.Errorf("gobworker: retention %v is negative", o.Retention)
	case o.RetryWindow < 0:
		return fmt.Errorf("gobworker: retry window %v is negative", o.RetryWindow)
	}
	for _, d := range o.Backoff {
		if d < 0 {
			return fmt.Errorf("gobworker: backoff %v is negative", d)
		}
	}
	return ValidateLocation(o.Location)
}

// ValidateLocation accepts only a fixed offset: it rejects a location whose offset changes between
// 1970 and 2100, including one that has since dropped daylight saving time.
func ValidateLocation(loc *time.Location) error {
	if loc == nil {
		return errors.New("gobworker: location is nil")
	}
	_, first := time.Date(1970, 1, 1, 0, 0, 0, 0, loc).Zone()
	for year := 1970; year <= 2100; year++ {
		for _, month := range []time.Month{time.January, time.April, time.July, time.October} {
			if _, off := time.Date(year, month, 1, 0, 0, 0, 0, loc).Zone(); off != first {
				return fmt.Errorf("gobworker: location %s has no fixed offset", loc)
			}
		}
	}
	return nil
}

const day = 24 * time.Hour

// Period names a scheduled task and says how often it runs. The scheduler process computes
// scheduled times from the list of periods alone, without opening the store or calling other services.
type Period struct {
	// Name is lowercase letters, digits and '-'.
	Name string
	// Every is the period, counted from midnight in Options.Location.
	Every time.Duration
}

// validate requires a name of lowercase letters, digits and '-', and a period of whole minutes that divides a day.
func (p Period) validate() error {
	if !validName(p.Name) {
		return fmt.Errorf("gobworker: schedule name %q is not lowercase letters, digits and '-'", p.Name)
	}
	if p.Every < time.Minute || p.Every > day || day%p.Every != 0 || p.Every%time.Minute != 0 {
		return fmt.Errorf("gobworker: schedule period %v is not whole minutes dividing a day", p.Every)
	}
	return nil
}

// floor truncates t to a period boundary counted from midnight in o.Location.
func (o Options) floor(p Period, t time.Time) time.Time {
	t = t.In(o.Location)
	midnight := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, o.Location)
	return midnight.Add(t.Sub(midnight).Truncate(p.Every))
}

// parse reads a scheduled time in o.TimeLayout and rejects one off the period boundaries.
func (o Options) parse(p Period, v string) (time.Time, error) {
	t, err := time.ParseInLocation(o.TimeLayout, v, o.Location)
	if err != nil {
		return time.Time{}, fmt.Errorf("gobworker: scheduled time %q is not in the form %s: %w", v, o.TimeLayout, err)
	}
	if !o.floor(p, t).Equal(t) {
		return time.Time{}, fmt.Errorf("gobworker: scheduled time %q is not on a boundary of period %v", v, p.Every)
	}
	return t.In(o.Location), nil
}

func (o Options) format(t time.Time) string { return t.In(o.Location).Format(o.TimeLayout) }

func validName(v string) bool {
	if v == "" {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

// ResolveOptions checks o and fills its zero fields with the library defaults, for the stores.
func ResolveOptions(o Options) (Options, error) {
	if err := o.validate(); err != nil {
		return Options{}, err
	}
	return o.withDefaults(), nil
}
