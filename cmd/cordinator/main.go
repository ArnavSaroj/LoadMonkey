package main

import (
	"ArnavSaroj/LoadMonkey.git/internal/config"
	cordinator "ArnavSaroj/LoadMonkey.git/internal/cordinator"
	"ArnavSaroj/LoadMonkey.git/proto/processMessageFiles"
	"log"
	"net"

	"google.golang.org/grpc"
)

//opening for cordinator which runs on port 9000 of localhost

func main() {
	const addrCoordinator = "localhost:50051"

	cfg := config.Config{}

	coord := cordinator.NewCordinator(addrCoordinator, cfg, 1)

	lis, err := net.Listen("tcp", addrCoordinator)
	if err != nil {
		log.Fatal(err)
	}

	grpcServer := grpc.NewServer()

	processMessageFiles.RegisterRegistrationMessageServiceServer(
		grpcServer,
		coord,
	)

	log.Printf("Coordinator listening on %s", addrCoordinator)

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatal(err)
	}
}