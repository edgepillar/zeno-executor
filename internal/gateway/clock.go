package gateway

import "time"

// SetClock replaces the engine's clock. The random chains of runtime use
// it: some of the engine's waits last ten minutes.
func (c *Chain) SetClock(now func() time.Time) { c.now = now }
