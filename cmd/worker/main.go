package main

import (
	"flag"
	"log"
	"net"

	"ArnavSaroj/LoadMonkey.git/internal/config"
	"ArnavSaroj/LoadMonkey.git/internal/worker"
	"ArnavSaroj/LoadMonkey.git/proto/processMessageFiles"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// main func which starts the worker server creates a new worker every time we start a new one
func main(){

	port:=flag.String("port","50052","worker port")

	flag.Parse()

var workerAddress="localhost:"+ *port
const addrCoordinator = "localhost:50051"

cfg := config.Config{}

selfconfigInfo:=worker.SelfConfigInfo{
Address:workerAddress,
CordinatorAddress: addrCoordinator,
}

r:=worker.Region(0)

worker:=worker.NewWorker(0,&r,cfg,selfconfigInfo)

lis,err:=net.Listen("tcp",workerAddress)

if err!=nil{
	log.Fatal(err)
}

grpcServer:=grpc.NewServer()
            
//as soon as worker starts it tries to contact cordinator

processMessageFiles.RegisterProcessMessagesServiceServer(grpcServer,worker,)

go func (){
log.Printf("worker listening on %s", workerAddress)

		if err := grpcServer.Serve(lis); err != nil {
			log.Fatal(err)
		}
	
	}()

// connect to cordinator
conn,err:=grpc.NewClient(addrCoordinator,grpc.WithTransportCredentials(insecure.NewCredentials()),
)

if err!=nil{
	log.Fatal(err)
}

defer conn.Close()

registratoinClient:=processMessageFiles.NewRegistrationMessageServiceClient(conn)

// call for registration 
ack,err:=worker.RegisterWorker(registratoinClient,workerAddress,r)

worker.Id=ack.WorkerId

if err!=nil{
	log.Fatal(err)
}

log.Printf("registered worker id=%d",ack.WorkerId)



//for keeping process alive
select{}

}

