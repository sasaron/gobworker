package gobworker

import (
	"time"
)

func Floor(o Options, d ScheduleDef, t time.Time) time.Time { return o.WithDefaults().floor(d, t) }

func Parse(o Options, d ScheduleDef, v string) (time.Time, error) {
	return o.WithDefaults().parse(d, v)
}
