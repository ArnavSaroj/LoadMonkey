package worker

import (
	"context"
	"math"
	"sync"
	"time"
)

type TokenBucket struct {
	requestConcurrentId uint32
	mu            sync.Mutex
	maxTokens     float64
	refillRate    float64
	lastTime      time.Time
	currentTokens float64
}

func createTokenBucket(id uint32,maxTokens float64,currentTokens float64)*TokenBucket{
return &TokenBucket{
	requestConcurrentId: id,
	mu:sync.Mutex{},
	maxTokens: maxTokens,
	lastTime:time.Now(),
	currentTokens:currentTokens,
}
}

func (tb *TokenBucket) allowReq() bool {

	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()

	elaspedTime := now.Sub(tb.lastTime).Abs().Seconds()
	tb.lastTime = now

	tb.currentTokens = min(tb.currentTokens + elaspedTime*(tb.refillRate))

	if tb.currentTokens >= 1 {
		tb.currentTokens = tb.currentTokens - 1
		return true
	}
	return false

}

// small helper func which allows to calculate how much time to wait before trying to send a request again
func (tb*TokenBucket)waitDuration()time.Duration{
tb.mu.Lock()

defer tb.mu.Unlock()

if tb.refillRate<=0{
	return 0
}

elasped:=time.Since(tb.lastTime).Seconds()

available:=math.Min(tb.maxTokens,tb.currentTokens+elasped*tb.refillRate)

if available>=1{
	return 0
}

needed:=1-available

return time.Duration((needed/tb.refillRate)*float64(time.Second))

}

// by default start from 1 requests and ramp every 5 seconds
// TODO ideally we should check for response and then go ahead but for now this seems fine
func (w *Worker) rampReq(targetRps *uint32, ctx context.Context, tb *TokenBucket) {

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	var maxTokens float64 = 10
	var refillRate float64 = 10
	inc := 10
	for {

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tb.mu.Lock()
			maxTokens = min(maxTokens+float64(inc*2), float64(*targetRps))
			refillRate = min(float64(*targetRps), refillRate*2)
			tb.maxTokens = maxTokens
			tb.refillRate = refillRate

			tb.mu.Unlock()
		}

	}

}

// suddenly inc requests
func (w *Worker) spikeReq(targetRps *uint32, ctx context.Context, tb *TokenBucket) {

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var maxTokens float64 = 10
	var refillRate float64 = 10
	inc := 2
	for {

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tb.mu.Lock()
			maxTokens = min(maxTokens*float64(inc), float64(*targetRps))
			refillRate = min(float64(*targetRps), refillRate*float64(inc))
			tb.maxTokens = maxTokens
			tb.refillRate = refillRate

			tb.mu.Unlock()
		}

	}

}

// stress requests keeps on increasing the request count till the application stops responding ,similar to spike but waits less time before increasing the token bucket
func (w *Worker) stressReq(targetRps *uint32, ctx context.Context, tb *TokenBucket) {

ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	var maxTokens float64 = 10
	var refillRate float64 = 10
	inc := 2
	for {

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tb.mu.Lock()
			maxTokens = min(maxTokens*float64(inc), float64(*targetRps))
			refillRate = min(float64(*targetRps), refillRate*float64(inc))
			tb.maxTokens = maxTokens
			tb.refillRate = refillRate

			tb.mu.Unlock()
		}

	}

}






func getMockLatency(homeRegion *Region, workerRegion *Region, mockLatencyOn bool) time.Time {
	if !mockLatencyOn {
		return time.Now()
	}

	if *homeRegion == IND {
		if *workerRegion == USA {
			return time.Now().Add(220 * time.Millisecond)
		} else if *workerRegion == EUROPE {
			return time.Now().Add(150 * time.Millisecond)
		}
	} else if *homeRegion == EUROPE {
		if *workerRegion == USA {
			return time.Now().Add(90 * time.Millisecond)
		} else if *workerRegion == IND {
			return time.Now().Add(150 * time.Millisecond)
		}
	} else if *homeRegion == USA {
		if *workerRegion == IND {
			return time.Now().Add(220 * time.Millisecond)
		} else if *workerRegion == EUROPE {
			return time.Now().Add(90 * time.Millisecond)
		}
	}
	return time.Now()
}
