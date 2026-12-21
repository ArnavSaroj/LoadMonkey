package cordinator

import (
	"ArnavSaroj/LoadMonkey.git/internal/config"
	"ArnavSaroj/LoadMonkey.git/internal/metric"
	"log"

	dataStreamingFiles "ArnavSaroj/LoadMonkey.git/proto/dataStreamingFiles"
	processMessageFiles "ArnavSaroj/LoadMonkey.git/proto/processMessageFiles"
	"context"
	"io"
	"sync"
	"time"

	grpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

type worker_status int
type Region int

const (
	idle    worker_status = 0
	working worker_status = 1
	failed  worker_status = 2
	waiting worker_status = 3
)

const (
	//more regions to be added later only india and usa europr for now
	REGION_UNSPECIFIED Region = iota
	IND
	USA
	EUROPE
)

type WorkerInfo struct {
	WorkerId      uint32
	WorkerStatus  worker_status
	WorkerAddr    string
	Region        Region
	LastHeartBeat time.Time
	Metrics       []*metric.Metrics
	mutex         sync.Mutex
}

type Cordinator struct {
	cordinatorAddr string //address of cordinator read from env vars or supplied
	WorkersInfo    []*WorkerInfo
	Mutex          sync.Mutex
	Config         config.Config
	TestId         uint32
	dataStreamingFiles.UnimplementedDataStreamingServiceServer
	processMessageFiles.UnimplementedRegistrationMessageServiceServer
	//hearbeat will also come here will do that later

}

func NewWorkerInfo(workerId uint32, worker_status worker_status, workerAddr string, region Region) *WorkerInfo {
	return &WorkerInfo{
		WorkerId:      workerId,
		WorkerStatus:  worker_status,
		WorkerAddr:    workerAddr,
		Region:        region,
		LastHeartBeat: time.Now(),
		Metrics:       make([]*metric.Metrics, 0),
		mutex:         sync.Mutex{},
	}
}

func NewCordinator(cordinatorAddr string, config config.Config, testId uint32) *Cordinator {

	c := &Cordinator{
		cordinatorAddr: cordinatorAddr,
		WorkersInfo:    make([]*WorkerInfo, 0),
		Mutex:          sync.Mutex{},
		Config:         config,
		TestId:         testId,
	}

	return c
}

func (c *Cordinator) StreamMetricsReadings(stream grpc.ClientStreamingServer[dataStreamingFiles.MessageRequest, dataStreamingFiles.AckStreaming]) error {

	var workerId uint32

	for {
		msg, err := stream.Recv()

		workerId = msg.GetWorkerId()

		if err == io.EOF {
			return stream.SendAndClose(&dataStreamingFiles.AckStreaming{
				Result:   true,
				WorkerId: workerId,
				TestId:   c.TestId,
			})
		}

		if err != nil {
			return err
		}
		//process all the received messages
		//check if its worker id is in the array and if not reject it  and test id are matching

		if msg.WorkerId == 0 {
			return status.Error(codes.InvalidArgument, "Worker Id is nil")
		}

		var found bool = false

		for _, w := range c.WorkersInfo {
			if w.WorkerId == workerId {
				found = true
				break
			}

		}

		if found == false {
			return status.Error(codes.NotFound, "The worker is not registered")
		}

		if c.TestId != msg.TestId {
			return status.Error(codes.PermissionDenied, "Test id not belongs to this test")
		}

		if msg.P90 < 0 || msg.P95 < 0 || msg.P99 < 0 || msg.Latency < 0 || msg.FailedRequests < 0 || msg.TotalRequests < 0 {

			return status.Error(codes.InvalidArgument, "Metrics cannot be less than 0")
		}

		//TODO A trim func which trims last of the oldest metrics on its own otherwise memory usage will keep rising forever

		currentMetric := &metric.Metrics{
			Interval_id:    msg.GetIntervalId(),
			P99:            msg.GetP99(),
			P95:            msg.GetP95(),
			P90:            msg.GetP90(),
			Latency:        msg.GetLatency(),
			FailedRequests: int(msg.GetFailedRequests()),
			TotalRequests:  int(msg.GetTotalRequests()),
		}

		for _, w := range c.WorkersInfo {
			if w.WorkerId == workerId {

				w.mutex.Lock()
				//update last seen to now 
				w.LastHeartBeat=time.Now()
				w.Metrics = append(w.Metrics, currentMetric)
				w.mutex.Unlock()
				break
			}
		}

	}

}

func (c *Cordinator) WorkerRegistrationMessage(ctx context.Context, workerRegMsg *processMessageFiles.WorkerRegistration) (*processMessageFiles.WorkerRegistrationAck, error) {

	log.Printf("New worker received")

	c.Mutex.Lock()

	newWorkerInfo := NewWorkerInfo(uint32(len(c.WorkersInfo)+1), 0, workerRegMsg.WorkerAddr, Region(workerRegMsg.Region))

	c.WorkersInfo = append(c.WorkersInfo, newWorkerInfo)
	c.Mutex.Unlock()

	return &processMessageFiles.WorkerRegistrationAck{
		Accepted: true, WorkerId: newWorkerInfo.WorkerId,
	}, nil

}

// Client side wrappers for grpc call

func (c *Cordinator) StartTestFunc(client processMessageFiles.ProcessMessagesServiceClient, workerId uint32, testId uint32, worker_status worker_status) (*processMessageFiles.StartTestAck, error) {

	req := &processMessageFiles.StartTest{
		WorkerId:     workerId,
		TestId:       testId,
		Begin:        true,
		WorkerStatus: processMessageFiles.WorkerStatus_name[1],
	}

	return client.StartTestMessage(
		context.Background(), req)

}

func (c *Cordinator) EndTestFunc(client processMessageFiles.ProcessMessagesServiceClient, workerId uint32, testId uint32) (*processMessageFiles.StopTestAck, error) {

	req := &processMessageFiles.StopTest{
		WorkerId: workerId,
		TestId:   testId,
	}

	return client.StopTestMessage(
		context.Background(), req)

}

func (c *Cordinator) InquireWorkerFunc(client processMessageFiles.ProcessMessagesServiceClient) (*processMessageFiles.InquireWorkerResponse, error) {

	ctx,cancel:=context.WithTimeout(context.Background(),3*time.Second)
	defer cancel()



	req := &processMessageFiles.InquireWorker{
		Status: "Hey?",
	}

	return client.InquireWorkerMessage(
		ctx, req)

}

func (c *Cordinator) SendConfigFunc(client processMessageFiles.ProcessMessagesServiceClient, config config.Config, workerId uint32) (*processMessageFiles.ConfigAck, error) {

	req := &processMessageFiles.ConfigInfo{
		WorkerId:    workerId,
		TestId:      c.TestId,
		URL:         config.URL,
		HttpMethod:  processMessageFiles.HttpMethod(config.Http_method),
		Duration:    int32(c.Config.Duration),
		RampConfig:  processMessageFiles.RampConfig(c.Config.Ramp_config),
		Timeout:     int32(c.Config.Timeout),
		Concurrency: int32(c.Config.Concurrency),
		Body:        config.Body,
		Interval:    durationpb.New(c.Config.Interval),
	}

	return client.SendConfigInfo(
		context.Background(), req)

}
