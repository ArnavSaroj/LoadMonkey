package Cordinator

import (
	"ArnavSaroj/LoadMonkey.git/internal/config"
	Worker "ArnavSaroj/LoadMonkey.git/internal/worker"
	pb "ArnavSaroj/LoadMonkey.git/proto"
	"io"
	"slices"
	"sync"

	grpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Cordinator struct {
	workers []*Worker.Worker
	mutex sync.Mutex
	config config.Config
	 TestId uint32
pb.UnimplementedDataStreamingServiceServer
	//hearbeat will also come here will do that later


}

func (c * Cordinator)StreamMetricsReadings( stream grpc.ClientStreamingServer[MessageRequest,pb.AckStreaming])error{
for{
	msg,err:=stream.Recv()

	if err==io.EOF{
		return stream.SendAndClose(&pb.AckStreaming{
			Success:true,
		})
	}

	if err!=nil{
		return err
	}
//process all the received messages 
	 //check if its worker id is in the array and if not reject it  and test id are matching

	if msg.workerId==nil{
		return status.Error(codes.InvalidArgument,"Worker Id is nil")
	}
	
if !slices.Contains(c.workers[:],msg.workerId){
	return status.Error(codes.NotFound,"The worker id not registered")
}

if c.TestId!=msg.TestId{
return status.Error(codes.PermissionDenied,"Test id not belongs to this test")
}

if msg.p90<0||msg.p99<0||msg.p95<0||msg.latency<0||msg.failedRequests<0||msg.totalRequests<0{
return status.Error(codes.InvalidArgument,"Metrics cannot be less than 0")
}

//func to add worker metrics



}
}


