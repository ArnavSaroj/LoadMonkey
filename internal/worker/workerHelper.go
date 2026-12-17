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
