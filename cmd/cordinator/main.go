package main

import (
	"ArnavSaroj/LoadMonkey.git/internal/config"
	cordinator "ArnavSaroj/LoadMonkey.git/internal/cordinator"
	appGui "ArnavSaroj/LoadMonkey.git/internal/gui"
	"ArnavSaroj/LoadMonkey.git/proto/dataStreamingFiles"
	"ArnavSaroj/LoadMonkey.git/proto/processMessageFiles"
	"fmt"
	"log"
	"net"
	"time"

	"google.golang.org/grpc"
)

func main() {
	const addrCoordinator = "localhost:50051"

	cfg := config.Config{
		URL:         "https://httpbin.org/get",
		Http_method: 1,
		Duration:    60,
		Ramp_config: 1,
		Timeout:     10,
		Concurrency: 3,
		Body:        "",
		TestId:      1,
		Interval:    2 * time.Second,
	}

	coord := cordinator.NewCordinator(
		addrCoordinator,
		cfg,
		1,
	)

	lis, err := net.Listen("tcp", addrCoordinator)
	if err != nil {
		log.Fatal(err)
	}

	grpcServer := grpc.NewServer()

	processMessageFiles.RegisterRegistrationMessageServiceServer(
		grpcServer,
		coord,
	)

	dataStreamingFiles.RegisterDataStreamingServiceServer(grpcServer,coord,)

	go func() {
		log.Printf("Coordinator listening on %s", addrCoordinator)

		if err := grpcServer.Serve(lis); err != nil {
			log.Fatal(err)
		}
	}()

//run test application
appGui.StartApp()


// 	// TEMPORARY TEST CODE
// 	time.Sleep(10 * time.Second)

// 	log.Printf("workers registered: %d", len(coord.WorkersInfo))

// 	for _, w := range coord.WorkersInfo {

// 		log.Printf("sending config to %s", w.WorkerAddr)

// 		conn, err := grpc.NewClient(
// 			w.WorkerAddr,
// 			grpc.WithTransportCredentials(
// 				insecure.NewCredentials(),
// 			),
// 		)

// 		if err != nil {
// 			log.Println(err)
// 			continue
// 		}

// 		client := processMessageFiles.NewProcessMessagesServiceClient(conn)

// 		_, err = coord.SendConfigFunc(
// 			client,
// 			cfg,
// 			w.WorkerId,
// 		)

// 		if err != nil {
// 			log.Println(err)
// 		} else {
// 			log.Println("config sent successfully")
// 		}

// _,err=coord.StartTestFunc(client,w.WorkerId,cfg.TestId,w.WorkerStatus)

// if err!=nil{
// 	log.Println(err)
// }else{
// 	log.Println("Start Test sent to worker id ",w.WorkerId)
// }

// _,err=coord.EndTestFunc(client,w.WorkerId,cfg.TestId)


// 		conn.Close()
// 	}


grpcServer.GracefulStop()

fmt.Println("Stopping succesfull")

}
