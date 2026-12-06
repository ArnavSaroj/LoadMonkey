package Worker

import (
	config "ArnavSaroj/LoadMonkey.git/internal/config"
	"ArnavSaroj/LoadMonkey.git/internal/metric"
	dataStreamingFiles "ArnavSaroj/LoadMonkey.git/proto"
	"context"
	"io"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"
)

//custom enum type to define worker_status and later for region too
//golang doesn't hv enum

type worker_status int

type Region int

const (
	//more regions to be added later only india and usa europr for now
	IND    Region = 1
	USA    Region = 2
	EUROPE Region = 3
)

const (
	idle    worker_status = 0
	working worker_status = 1
	failed  worker_status = 2
)

type Worker struct {
	Id            uint32
	Mutex         sync.Mutex
	Worker_status worker_status
	RegionId      *Region
	Metrics       []*metric.Metrics
	Config        config.Config
}

type RequestResult struct {
	StatusCode int
	StartedAt  time.Time
	EndedAt    time.Time
	Error      error
}

func NewWorker(id uint32, regionId *Region, config config.Config) *Worker {

	return &Worker{
		Id:            id,
		Mutex:         sync.Mutex{},
		RegionId:      regionId,
		Worker_status: 0,
		Metrics:       []*metric.Metrics{},
		Config:        config,
	}

}

//Main orchestrator which runs when asked to start tasks
//1.Running processRequest
//2.Calls aggregrator function and  Sends to the cordinator with intervalId

func (w *Worker) RunWorker() error {

intervalId:=uint32(1)
ctx:=context.Background()

//TODO currently send a grpc message every 4 seconds later we will include this in config





}

//Fields response exposes
// type Response struct {
//     Status           string // e.g. "200 OK"
//     StatusCode       int    // e.g. 200
//     Proto            string // e.g. "HTTP/1.0"
//     ProtoMajor       int    // e.g. 1
//     ProtoMinor       int    // e.g. 0
//     Header           Header
//     Body             io.ReadCloser
//     ContentLength    int64
//     TransferEncoding []string
//     Close            bool
//     Uncompressed     bool
//     Trailer          Header
//     Request          *Request
//     TLS              *tls.ConnectionState
// }

// process request has four functions currently might have more in future , now I can only think of this
// 1.make sync wait group
// 2.Spawn as many go routines as concurrency -Each go routine independently sends requests
// 3.Aggregate all results and pass it to main Run
// 4.Check that duration
func (w *Worker) processRequests(ctx context.Context) ([]*RequestResult, error) {

	var wg sync.WaitGroup

	results := make(chan *RequestResult, w.Config.Concurrency)

	for i := 0; i < w.Config.Concurrency; i++ {
		wg.Add(1)

		go func(ctx context.Context) {
			defer wg.Done()

			//passing and listening ctx if its done return otherwise timeout
			select {
			case <-ctx.Done():
				return
			default:
			}

			result, err := w.sendGetRequest(ctx) //test for only get first then later

			if err == nil {
				results <- result
			}

		}(ctx)

	}

	wg.Wait()
	close(results)

	//Perform aggregation

	aggregatedResults := make([]*RequestResult, 0, w.Config.Concurrency)

	for individualMetricResult := range results {
		aggregatedResults = append(aggregatedResults, individualMetricResult)
	}

	return aggregatedResults, nil

}

// request for get func, returns status code only for now
func (w *Worker) sendGetRequest(ctx context.Context) (*RequestResult, error) {

	startTime := time.Now()

	//for duration passed a context from top
	req, err := http.NewRequestWithContext(ctx, "GET", w.Config.URL, nil) //for now in body passing nil

	if err != nil {
		return nil, err
	}

	//for timeout if response takes greater than this time
	client := http.Client{
		Timeout: time.Duration(w.Config.Timeout) * time.Second,
	}

	resp, err := client.Do(req)

	if err != nil {
		return &RequestResult{
		StatusCode: 0,
		StartedAt:  startTime,
		EndedAt:    time.Now(),
		Error:      err,
	}, nil
	}

	defer resp.Body.Close()

	_, err = io.ReadAll(resp.Body)

	if err != nil {
		return nil, err
	}

	endTime := time.Now()

	//read status code to decide to add where in metrics,all of these should be returned at end and should be collected for the metrics
	statusCode := resp.StatusCode

	//TODO add to metrics for status code and eventually other details

	return &RequestResult{
		StatusCode: statusCode,
		StartedAt:  startTime,
		EndedAt:    endTime,
		Error:      nil,
	}, nil

}

// Functions
// 1.Take interval id from run worker
// 2.Combine results into format of message request
func (w *Worker) processResults(requestResultArray []*RequestResult, intervalId uint32) (resultMsg *dataStreamingFiles.MessageRequest) {

	var latency, P99, P90, P95 int32
	var sum int64
	var FailedRequests, TotalRequests int32
	var latencyArray []int64

	//Get latency in an array and sort before doing anything
slices.Sort(latencyArray)

	for i := 0; i < len(requestResultArray); i++ {
		sum = sum + (requestResultArray[i].EndedAt.Sub(requestResultArray[i].StartedAt).Milliseconds())

		latencyArray = append(latencyArray, int64(requestResultArray[i].EndedAt.Sub(requestResultArray[i].StartedAt).Milliseconds()))
	}
	latency = int32(sum / int64(len(requestResultArray)))

	//now calculate all p99,p95 and p90
	lengthOfLatencyArray:=int32(len(latencyArray))


P90=lerp(latencyArray,90,lengthOfLatencyArray)
P95=lerp(latencyArray,95,lengthOfLatencyArray)
P99=lerp(latencyArray,99,lengthOfLatencyArray)
TotalRequests=lengthOfLatencyArray

//for now failed requests are those which  get status code of 4XX
for i:=range requestResultArray{
	
	if requestResultArray[i].Error!=nil {
		FailedRequests++;
	}
}


return &dataStreamingFiles.MessageRequest{
WorkerId: w.Id,
TestId: w.Config.TestId,
P99: P99,
P95: P95,
P90:P90,
Latency: latency,
FailedRequests: FailedRequests,
TotalRequests: TotalRequests,
IntervalId: intervalId,
}


}

// short func for linear interpolation , will likely move this to own shared helper later

func lerp(latencies []int64, p int32, n int32) int32 {

    position := (float64(p) / 100.0) * float64(n-1)

    lower := int(math.Floor(position))
    upper := int(math.Ceil(position))

    fraction := position - float64(lower)

    value := float64(latencies[lower]) +
        fraction*(float64(latencies[upper])-float64(latencies[lower]))

    return int32(value)
}