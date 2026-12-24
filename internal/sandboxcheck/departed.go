package sandboxcheck

import "time"

// DepartedGrace is how long a job's last idle verdict stays readable through
// LastIdleVerdict after the job stops being evaluated (it started running,
// was held, or lost its Pelican inputs). A job that leaves the queue loses it
// at the next cycle.
const DepartedGrace = 15 * time.Minute

type departedVerdict struct {
	v     JobVerdict
	since time.Time
}

// LastIdleVerdict returns the job's current verdict, or else the last one it
// had while idle, if that was within DepartedGrace and the job is still in
// the queue.
func (c *Checker) LastIdleVerdict(id JobID) (JobVerdict, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.verdicts[id]; ok {
		return v, true
	}
	d, ok := c.departed[id]
	if !ok || c.now().Sub(d.since) >= DepartedGrace {
		return JobVerdict{}, false
	}
	return d.v, true
}

// retainDeparted keeps the verdicts of jobs that are still queued but no
// longer evaluated, and drops those past the grace period, those evaluated
// again, and those of jobs that left the queue. At most one entry per queued
// job. Caller holds c.mu and has not yet replaced c.verdicts with next.
func (c *Checker) retainDeparted(next map[JobID]JobVerdict, present map[JobID]bool, now time.Time) {
	if c.departed == nil {
		c.departed = map[JobID]departedVerdict{}
	}
	for id, v := range c.verdicts {
		if _, still := next[id]; !still && present[id] {
			c.departed[id] = departedVerdict{v: v, since: now}
		}
	}
	for id, d := range c.departed {
		if _, back := next[id]; back || !present[id] || now.Sub(d.since) >= DepartedGrace {
			delete(c.departed, id)
		}
	}
}
