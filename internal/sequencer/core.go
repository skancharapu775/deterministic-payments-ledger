package sequencer

import "time"

// StreamCore is the step-driven epoch closer. Production drives it from
// loop. Simulation asks the same close rules on a simulated clock.
type StreamCore struct {
	seq *Sequencer
}

// NewStreamCore binds the closer to one sequencer.
func NewStreamCore(s *Sequencer) *StreamCore {
	return &StreamCore{seq: s}
}

// ShouldClose reports whether the open batch should become an epoch now.
func (c *StreamCore) ShouldClose(batch []pending, opened, lastArrival, lastClose time.Time, rate float64, capDur time.Duration, now time.Time) bool {
	return c.seq.shouldClose(batch, opened, lastArrival, lastClose, rate, capDur, now) || c.seq.sysOnlyReady(batch, lastClose, now)
}

// NextWait is how long the closer waits before asking again.
func (c *StreamCore) NextWait(batch []pending, opened, lastArrival, lastClose time.Time, rate float64, capDur time.Duration) time.Duration {
	return c.seq.nextCloseWait(batch, opened, lastArrival, lastClose, rate, capDur)
}
