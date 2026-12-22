package cordinator

import (
	"ArnavSaroj/LoadMonkey.git/proto/processMessageFiles"
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Just calls and creates go routine for each worker
func (c *Cordinator) monitorWorker(client processMessageFiles.ProcessMessagesServiceClient) {

	for i := 0; i < len(c.WorkersInfo); i++ {

		go c.watchWorker(c.WorkersInfo[i], client)

	}
}

// this func will be run in go routine when run it checks every 1 second
// Func include sending inquire message to worker ;wait till timeout or upto 3 seconds , if it responds good enough if not retry up to 3 times before finally marking worker status as failed
func (c *Cordinator) watchWorker(wInfo *WorkerInfo, client processMessageFiles.ProcessMessagesServiceClient) {

	// check every second
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for range ticker.C {
		wInfo.mutex.Lock()

		timeSince := time.Since(wInfo.LastHeartBeat)
		originalHeartBeat := wInfo.LastHeartBeat
		wInfo.mutex.Unlock()
		success := false
		if timeSince > 3*time.Second {

			backoff := 1 * time.Second

			for i := 0; i < 3; i++ {

				_, err := c.InquireWorkerFunc(client)

				if err != nil {
					if status.Code(err) == codes.DeadlineExceeded {

						if i == 2 {
							fmt.Println("No response received after 3 attempts, worker will be marked as dead ")
							break
						} else {
							fmt.Println("No response received within 3 seconds , retrying ")
						}

						time.Sleep(backoff)

						backoff = backoff * 2
					} else {
						fmt.Println("Worker rpc failed", err)
						break
					}
				} else {
					wInfo.mutex.Lock()
					wInfo.LastHeartBeat = time.Now()
					wInfo.WorkerStatus = 1
					wInfo.mutex.Unlock()
					success = true
					break
				}

			}

		}

		if success {
			continue
		}

		// if still difference is greater means it has since died most prolly so mark it inactive,check again cos a new heart beat may arrive while retrying

		wInfo.mutex.Lock()

		if wInfo.LastHeartBeat.Equal(originalHeartBeat) && time.Since(wInfo.LastHeartBeat) > 7*time.Second {
			wInfo.WorkerStatus = 2
		}
		wInfo.mutex.Unlock()

	}

}


//same func as montiro worker watches over but for trimming 
func (c *Cordinator) monitorTrimming(context context.Context) {

	for i := 0; i < len(c.WorkersInfo); i++ {

		go trimOldResults(c.WorkersInfo[i],1250,context)

	}
}


// trims the oldest portion of the batch takes a size and cuts those parts
// A very basic trim func which trims if size grows beyond 5 mb means about 1250 size, will trim to about 500
// TODO will later pair with saving to db
func trimOldResults(targetedArray *WorkerInfo, maxMetricSize int, ctx context.Context) {

	//check every 5 seconds
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {

		select {
		case <-ctx.Done():
			return

		case <-ticker.C:

			keepMetrics := 500
			targetedArray.mutex.Lock()

			if len(targetedArray.Metrics) > maxMetricSize {
				start := len(targetedArray.Metrics) - keepMetrics

				targetedArray.Metrics = targetedArray.Metrics[start:]

			}
			targetedArray.mutex.Unlock()
		}

	}

}


