package bq2es

import (
	"math/rand"
	"sync"
	"time"
)

// byteLimiter bounds the number of bytes that are being sent to Elasticsearch at the same time by
// all the bulk threads. Elasticsearch rejects (429) the bulk operations once the bytes in flight
// exceed its indexing pressure limit (10% of the heap by default), so the threads wait here
// instead of overloading the cluster. A nil limiter does not limit anything.
type byteLimiter struct {
	mu   sync.Mutex
	cond *sync.Cond
	max  int64
	used int64
}

func newByteLimiter(max int64) *byteLimiter {
	l := &byteLimiter{max: max}
	l.cond = sync.NewCond(&l.mu)
	return l
}

// acquire blocks until n bytes are available and returns the amount reserved, which must be
// passed to release. A request bigger than the whole limit is capped so it can still proceed
// (alone) instead of waiting forever.
func (l *byteLimiter) acquire(n int64) int64 {
	if l == nil {
		return 0
	}
	if n > l.max {
		n = l.max
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.used+n > l.max {
		l.cond.Wait()
	}
	l.used += n
	return n
}

func (l *byteLimiter) release(n int64) {
	if l == nil || n == 0 {
		return
	}
	l.mu.Lock()
	l.used -= n
	l.mu.Unlock()
	l.cond.Broadcast()
}

// retryDelay is an exponential backoff (base, 2*base, 4*base... up to max) with +-50% jitter so
// the threads do not retry all at the same moment.
func retryDelay(attempt int, base, max time.Duration) time.Duration {
	d := base
	for i := 0; i < attempt && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	return time.Duration(float64(d) * (0.5 + rand.Float64()))
}
