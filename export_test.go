package gobworker

import (
	"time"
)

func Floor(o Options, p Period, t time.Time) time.Time { return o.WithDefaults().floor(p, t) }

func Parse(o Options, p Period, v string) (time.Time, error) {
	return o.WithDefaults().parse(p, v)
}
