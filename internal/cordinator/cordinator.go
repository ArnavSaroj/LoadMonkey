package Cordinator

import (
	"ArnavSaroj/LoadMonkey.git/internal/config"
	Worker "ArnavSaroj/LoadMonkey.git/internal/worker"
	dataStreamingFiles "ArnavSaroj/LoadMonkey.git/proto/dataStreamingFiles"
	processMessageFiles "ArnavSaroj/LoadMonkey.git/proto/processMessageFiles"
	"context"
	"io"
	"sync"

	grpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Cordinator struct {
	cordinatorAddr string //address of cordinator read from env vars or supplied
	workers []*Worker.Worker
	mutex   sync.Mutex
	config  config.Config
	TestId  uint32
	Region []*Worker.Region
	dataStreamingFiles.UnimplementedDataStreamingServiceServer
	processMessageFiles.UnimplementedProcessMessagesServiceServer
	//hearbeat will also come here will do that later

}

func NewCordinator(cordinatorAddr string  ,numWorkers uint32, config config.Config, testId uint32,region []*Worker.Region) *Cordinator {

	c := &Cordinator{
cordinatorAddr: cordinatorAddr,
		workers: make([]*Worker.Worker, 0, numWorkers),
		mutex:   sync.Mutex{},
		config:  config,
		TestId:  testId,
		Region:region ,
	}

	for i := uint32(0); i < numWorkers; i++ {
		w := Worker.NewWorker(i, c.Region[int(i)], config,)

		c.workers = append(c.workers, w)
	}

	return c
}

func (c *Cordinator) StreamMetricsReadings(stream grpc.ClientStreamingServer[dataStreamingFiles.MessageRequest, dataStreamingFiles.AckStreaming]) error {
	for {
		msg, err := stream.Recv()
//change this to continously keep on sending responses
		if err == io.EOF {
			return stream.SendAndClose(&dataStreamingFiles.AckStreaming{
				Result: true,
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

var found bool=false

for _,w:=range c.workers{
	if w.Id==msg.WorkerId{
		found=true;
	}
	break
}

if found==false{
	return status.Error(codes.NotFound,"The worker is not registered")
}


		if c.TestId != msg.TestId {
			return status.Error(codes.PermissionDenied, "Test id not belongs to this test")
		}

		

		if msg.P90 < 0 || msg.P95 < 0 || msg.P99 < 0 || msg.Latency < 0 || msg.FailedRequests < 0 || msg.TotalRequests < 0 {

			return status.Error(codes.InvalidArgument, "Metrics cannot be less than 0")
		}

		//TODO func to process worker metrics

	}
}







