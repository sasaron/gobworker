package gobworker

import (
	"fmt"
	"time"
)

func Floor(o Options, p Period, t time.Time) time.Time { return o.WithDefaults().floor(p, t) }

func Parse(o Options, p Period, v string) (time.Time, error) {
	return o.WithDefaults().parse(p, v)
}

// Concurrency lists each lane of l as name=concurrency, in configuration order.
func Concurrency[M Message](l *Loop[M]) []string {
	var s []string
	for _, ln := range l.lanes {
		s = append(s, fmt.Sprintf("%s=%d", ln.name, ln.concurrency))
	}
	return s
}
