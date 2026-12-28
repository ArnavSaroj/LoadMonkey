package worker

import (
	config "ArnavSaroj/LoadMonkey.git/internal/config"
	"ArnavSaroj/LoadMonkey.git/internal/metric"
	dataStreamingFiles "ArnavSaroj/LoadMonkey.git/proto/dataStreamingFiles"
	"ArnavSaroj/LoadMonkey.git/proto/processMessageFiles"
	"context"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

//custom enum type to define worker_status and later for region too
//golang doesn't hv enum

type worker_status int

type Region int

const (
	//more regions to be added later only india and usa europr for now
	REGION_UNSPECIFIED Region = iota
	IND
	USA
	EUROPE
)

const (
	idle    worker_status = 0
	working worker_status = 1
	failed  worker_status = 2
	waiting worker_status = 3
)

type Worker struct {
	Id             uint32
	Mutex          sync.Mutex
	Worker_status  worker_status
	RegionId       *Region
	Metrics        []*metric.Metrics
	Config         config.Config
	selfConfigInfo SelfConfigInfo
	running        bool
	client         *http.Client
	processMessageFiles.UnimplementedProcessMessagesServiceServer
}

type RequestResult struct {
	StatusCode int
	StartedAt  time.Time
	EndedAt    time.Time
	Error      error
}

type SelfConfigInfo struct {
	Address           string //format "localhost:5001"
	CordinatorAddress string //set by env var supplied at start
}

func NewWorker(id uint32, regionId *Region, config config.Config, selfConfigInfo SelfConfigInfo) *Worker {

	return &Worker{
		Id:             id,
		Mutex:          sync.Mutex{},
		RegionId:       regionId,
		Worker_status:  0,
		Metrics:        []*metric.Metrics{},
		Config:         config,
		selfConfigInfo: selfConfigInfo,
		running:        false,
		client:         nil,
	}

}

//Main orchestrator which runs when asked to start tasks
//1.Running processRequest
//2.Calls aggregrator function and  Sends to the cordinator with intervalId

func (w *Worker) RunWorker(ctx context.Context, stream grpc.ClientStreamingClient[dataStreamingFiles.MessageRequest, dataStreamingFiles.AckStreaming]) error {

	intervalId := uint32(1)
	ctx, cancel := context.WithTimeout(ctx, time.Duration(w.Config.Duration)*time.Second)

	defer cancel()
	fmt.Println("Processing Request have started")

	results := w.processRequests(ctx)
	batches := w.batchResults(results, w.Config.Interval)

	for batch := range batches {
		msg := w.processResults(batch, intervalId)

		if err := stream.Send(msg); err != nil {
			fmt.Println("Error is ", err)
			cancel()
			//drain batches so batcher can exit
			for range batches {
				fmt.Println("REached here cancel")

			}

			_, recvErr := stream.CloseAndRecv()
			if recvErr != nil {
				fmt.Println("receive error on closing is ", recvErr)
				return recvErr
			}
			return err
		}
		intervalId++

	}
	_, err := stream.CloseAndRecv()
	fmt.Println("Stream close and receive", err)
	return err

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
func (w *Worker) processRequests(ctx context.Context) <-chan *RequestResult {

	var wg sync.WaitGroup

	results := make(chan *RequestResult, w.Config.Concurrency)
	for i := 0; i < w.Config.Concurrency; i++ {
		wg.Add(2)

		//all start with default value 10
		concurrentTokenBucket := createTokenBucket(uint32(i), 10, 10)

		//used for sending requests runs in another go routine
		go func(ctx context.Context) {
			defer wg.Done()
			for {

				//wait for the time , double check again in case refill rate changed during the time we were waiting

				for {
					if ctx.Err() != nil {
						return
					}
					if concurrentTokenBucket.allowReq() {
						break
					}

					wait := concurrentTokenBucket.waitDuration()

					select {
					case <-ctx.Done():
						return
					case <-time.After(wait):
					}

				}

				if ctx.Err() != nil {
					return
				}

				result := w.sendRequests(ctx)

				if ctx.Err() != nil {
					return
				}

				select {
				case results <- result:
					//When its waiting and test is over so its just stops waiting otherwise it continues waiting
				case <-ctx.Done():
					return //test over so exit
				}

			}
		}(ctx)
		// this go routine calls the req func which changes the token bucket limits
		go func(ctx context.Context) {
			defer wg.Done()

			rampConfigInfo := w.Config.Ramp_config

			if rampConfigInfo == 0 || rampConfigInfo == 1 {
				return
			}

			var execute func()

			switch rampConfigInfo {
			case 2:
				execute = func() {
					w.rampReq(w.Config.TargetRps, ctx, concurrentTokenBucket)
				}
			case 3:
				execute = func() {
					w.stressReq(w.Config.TargetRps, ctx, concurrentTokenBucket)

				}
			case 4:
				execute = func() {
					w.spikeReq(w.Config.TargetRps, ctx, concurrentTokenBucket)

				}
			default:
				return
			}

			// execute the func 
			execute()

		}(ctx)

	}

	go func() {
		wg.Wait()
		close(results)
	}()
	//A badger func continuosly batches the results

	// aggregatedResults := make([]*RequestResult, 0, w.Config.Concurrency)

	// for individualMetricResult := range results {
	// 	aggregatedResults = append(aggregatedResults, individualMetricResult)
	// }

	// return aggregatedResults, nil

	return results

}

// request for get func, returns status code only for now
func (w *Worker) sendRequests(ctx context.Context) *RequestResult {

	startTime := time.Now()

	//for duration passed a context from top

	req, err := http.NewRequestWithContext(ctx, w.Config.ConvertHttpMethod(), w.Config.URL, strings.NewReader(w.Config.Body))

	if err != nil {
		return &RequestResult{
			StatusCode: 0,
			StartedAt:  startTime,
			EndedAt:    time.Now(),
			Error:      err,
		}
	}

	//for timeout if response takes greater than this time

	resp, err := w.client.Do(req)

	if err != nil {

		return &RequestResult{
			StatusCode: 0,
			StartedAt:  startTime,
			EndedAt:    getMockLatency((*Region)(&w.Config.HomeRegion), w.RegionId, w.Config.MockLatency),
			Error:      err,
		}

	}

	defer resp.Body.Close()
	//read status code to decide to add where in metrics,all of these should be returned at end and should be collected for the metrics
	statusCode := resp.StatusCode
	_, err = io.ReadAll(resp.Body)

	if err != nil {
		return &RequestResult{
			StatusCode: statusCode,
			StartedAt:  startTime,
			EndedAt:    getMockLatency((*Region)(&w.Config.HomeRegion), w.RegionId, w.Config.MockLatency),
			Error:      err,
		}
	}

	endTime := getMockLatency((*Region)(&w.Config.HomeRegion), w.RegionId, w.Config.MockLatency)

	return &RequestResult{
		StatusCode: statusCode,
		StartedAt:  startTime,
		EndedAt:    endTime,
		Error:      nil,
	}

}

// Functions
// 1.Take interval id from run worker
// 2.Combine results into format of message request
func (w *Worker) processResults(requestResultArray []*RequestResult, intervalId uint32) (resultMsg *dataStreamingFiles.MessageRequest) {

	var latency, P99, P90, P95 int32
	var sum int64
	var FailedRequests, TotalRequests int32
	var latencyArray []int64

	//clean up array before moving further
	// requestResultArray = w.actualLength(requestResultArray)
	//Get latency in an array and sort before doing anything

	for i := 0; i < len(requestResultArray); i++ {
		sum = sum + (requestResultArray[i].EndedAt.Sub(requestResultArray[i].StartedAt).Milliseconds())

		latencyArray = append(latencyArray, int64(requestResultArray[i].EndedAt.Sub(requestResultArray[i].StartedAt).Milliseconds()))
	}

	if len(requestResultArray) == 0 {
		return &dataStreamingFiles.MessageRequest{
			WorkerId:       w.Id,
			TestId:         w.Config.TestId,
			P99:            0,
			P95:            0,
			P90:            0,
			Latency:        0,
			FailedRequests: 0,
			TotalRequests:  0,
			IntervalId:     intervalId,
		}
	}

	slices.Sort(latencyArray)

	latency = int32(sum / int64(len(requestResultArray)))

	//now calculate all p99,p95 and p90
	lengthOfLatencyArray := int32(len(latencyArray))

	P90 = lerp(latencyArray, 90, lengthOfLatencyArray)
	P95 = lerp(latencyArray, 95, lengthOfLatencyArray)
	P99 = lerp(latencyArray, 99, lengthOfLatencyArray)
	TotalRequests = lengthOfLatencyArray

	for i := range requestResultArray {

		if requestResultArray[i].Error != nil {

			FailedRequests++

		}
	}

	return &dataStreamingFiles.MessageRequest{
		WorkerId:       w.Id,
		TestId:         w.Config.TestId,
		P99:            P99,
		P95:            P95,
		P90:            P90,
		Latency:        latency,
		FailedRequests: FailedRequests,
		TotalRequests:  TotalRequests,
		IntervalId:     intervalId,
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

// Badger func added later cos I forgot to do batchingg lmao
func (w *Worker) batchResults(resultsInput <-chan *RequestResult, interval time.Duration) <-chan []*RequestResult {

	//main channel
	output := make(chan []*RequestResult, 1)

	go func() {
		defer close(output)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		//Little optimization so that batch has enough size
		batch := make([]*RequestResult, 0, 1024)

		for {
			select {
			//
			case r, ok := <-resultsInput:
				//if ok not true means Input channel is closed , so send whatever is left in batch and return to close(output)
				if !ok {
					if len(batch) > 0 {
						output <- batch
					}
					return
				}
				// If ok true,append r to batch
				batch = append(batch, r)
				//4seconds have passed send batch to output
			case <-ticker.C:
				output <- batch
				batch = make([]*RequestResult, 0, 1024) //make a fresh slice or reset

			}
		}

	}()

	return output

}

// func which removes all the noise from array and returns correct length.
// Not needed any more but keep it just in case
func (w *Worker) actualLength(requestResultArray []*RequestResult) []*RequestResult {

	cleanedArray := make([]*RequestResult, 0, len(requestResultArray))

	for i := range requestResultArray {

		if requestResultArray[i].Error != nil {
			if requestResultArray[i].Error != context.DeadlineExceeded {
				cleanedArray = append(cleanedArray, requestResultArray[i])

			}
		} else {
			cleanedArray = append(cleanedArray, requestResultArray[i])
		}
	}
	return cleanedArray

}

//Grpc messages definition

func (w *Worker) SendConfigInfo(ctx context.Context, configInfo *processMessageFiles.ConfigInfo) (*processMessageFiles.ConfigAck, error) {

	if w.running {
		return nil, status.Error(codes.FailedPrecondition, "Test already running")
	}

	if configInfo.WorkerId != w.Id {
		return nil, status.Error(codes.NotFound, "Worker Id doesnt belong to this worker , incorrect Id")
	}

	if configInfo.URL == "" {
		return nil, status.Error(codes.InvalidArgument, "url cannot be empty")
	}

	fmt.Printf("Received config info from cordinator ")

	w.Mutex.Lock()

	//include in worker config
	w.Config.URL = configInfo.URL
	w.Config.Http_method = config.Http_method(configInfo.HttpMethod)
	w.Config.Duration = int(configInfo.Duration)
	w.Config.Timeout = int(configInfo.Timeout)
	w.Config.Concurrency = int(configInfo.Concurrency)
	w.Config.Body = configInfo.Body
	w.Config.Ramp_config = config.Ramp_config(configInfo.RampConfig)
	w.Config.TestId = configInfo.TestId
	w.Config.Interval = configInfo.Interval.AsDuration()
	w.Config.MockLatency = configInfo.MockLatency
	w.Config.HomeRegion = config.Region(configInfo.HomeRegion)

	w.client = &http.Client{Timeout: time.Duration(w.Config.Duration) * time.Second}

	// initialise new socket connection and drop old
	if w.client != nil {
		w.client.CloseIdleConnections()
	}

	w.Mutex.Unlock()

	return &processMessageFiles.ConfigAck{
		WorkerId: w.Id,
		TestId:   w.Config.TestId,
		Result:   true,
	}, nil
}

// this converts running to true
func (w *Worker) StartTestMessage(ctx context.Context, startTestInfo *processMessageFiles.StartTest) (*processMessageFiles.StartTestAck, error) {

	fmt.Println("Received Start Test Message")

	if startTestInfo.WorkerId != w.Id {
		return nil, status.Error(codes.NotFound, "WorkerId not belong to this id ")
	}

	if startTestInfo.TestId != w.Config.TestId {
		return nil, status.Error(codes.NotFound, "Incorrect test id")
	}
	w.Mutex.Lock()

	if startTestInfo.Begin == true {
		w.running = true
	}

	w.Mutex.Unlock()

	go func() {
		conn, err := grpc.NewClient(w.selfConfigInfo.CordinatorAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))

		if err != nil {
			log.Fatal(err)
		}
		defer conn.Close()

		client := dataStreamingFiles.NewDataStreamingServiceClient(conn)

		stream, err := client.StreamMetricsReadings(context.Background())

		if err != nil {
			fmt.Println(err)
			return
		}

		_ = w.RunWorker(context.Background(), stream)
		fmt.Println("Streaming completed")

	}()

	return &processMessageFiles.StartTestAck{
		WorkerId: w.Id,
		TestId:   w.Config.TestId,
		Result:   true,
	}, nil

}

func (w *Worker) StopTestMessage(ctx context.Context, stopTestInfo *processMessageFiles.StopTest) (*processMessageFiles.StopTestAck, error) {

	if stopTestInfo.WorkerId != w.Id {
		return nil, status.Error(codes.NotFound, "WorkerId not belong to this id ")
	}

	if stopTestInfo.TestId != w.Config.TestId {
		return nil, status.Error(codes.NotFound, "Incorrect test id")
	}

	fmt.Println("Stop test message received ")

	w.Mutex.Lock()

	w.running = false
	w.Worker_status = 0
	w.Mutex.Unlock()
	return &processMessageFiles.StopTestAck{
		WorkerId: w.Id,
		TestId:   w.Config.TestId,
		Result:   true,
	}, nil

}

func (w *Worker) InquireWorkerMessage(ctx context.Context, inquireMsg *processMessageFiles.InquireWorker) (*processMessageFiles.InquireWorkerResponse, error) {

	return &processMessageFiles.InquireWorkerResponse{
		WorkerId:       w.Id,
		TestId:         w.Config.TestId,
		StatusResponse: "Alive",
		WorkerStatus:   processMessageFiles.WorkerStatus(w.Worker_status),
	}, nil

}

func (w *Worker) RegisterWorker(client processMessageFiles.RegistrationMessageServiceClient, workerAddr string, region Region) (*processMessageFiles.WorkerRegistrationAck, error) {

	req := &processMessageFiles.WorkerRegistration{
		WorkerAddr: workerAddr,
		Region:     processMessageFiles.Region(region),
	}

	return client.WorkerRegistrationMessage(context.Background(), req)

}
