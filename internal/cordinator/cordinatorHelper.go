package cordinator

import (
	"ArnavSaroj/LoadMonkey.git/proto/processMessageFiles"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
success:=false 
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
					wInfo.WorkerStatus=1
					wInfo.mutex.Unlock()
					success=true
					break
				}

			}

		}

		if success{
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
