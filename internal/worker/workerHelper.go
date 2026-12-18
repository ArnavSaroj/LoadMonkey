package worker

import (
	"sync"
	"time"
)

// works like an token bucket controls ramp config
func (w *Worker) RateLimiter(mu *sync.Mutex, maxTokens float64, minTokens float64, refillRate *float64, lastTime *time.Time, currentTokens *float64) bool {

	mu.Lock()
	defer mu.Unlock()
	now := time.Now()

	elaspedTime := now.Sub(*lastTime).Abs().Seconds()

	*lastTime = now

	*currentTokens = min(
		*currentTokens+elaspedTime*(*refillRate),
		maxTokens,
	)
	if *currentTokens >= 1 {
		*currentTokens = *currentTokens - 1
		return true
	}

	return false

}

func (w *Worker) rampReq() {

}

func (w *Worker) spikeReq() {

}

func (w *Worker) stressReq() {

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
