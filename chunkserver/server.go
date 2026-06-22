package chunkserver

import (
	"context"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/hsce/tinygfs/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Server struct {
	pb.UnimplementedChunkserverServer

	address string
	storage *Storage
}

func NewServer(address string, storage *Storage) *Server {
	return &Server{
		address: address,
		storage: storage,
	}
}

func (s *Server) ReadChunk(ctx context.Context, req *pb.ReadChunkRequest) (*pb.ReadChunkResponse, error) {
	data, eof, err := s.storage.Read(req.ChunkHandle, int(req.Offset), int(req.Length))
	if err != nil {
		return nil, err
	}
	return &pb.ReadChunkResponse{
		Data: data,
		Eof:  eof,
	}, nil
}

func (s *Server) RecordAppend(ctx context.Context, req *pb.RecordAppendRequest) (*pb.RecordAppendResponse, error) {
	version, exists := s.storage.GetVersion(req.ChunkHandle)
	if !exists {

		s.storage.SetVersion(req.ChunkHandle, req.ChunkVersion)
		version = req.ChunkVersion
	} else if version < req.ChunkVersion {

		s.storage.SetVersion(req.ChunkHandle, req.ChunkVersion)
		version = req.ChunkVersion
	}


	offset, err := s.storage.Append(req.ChunkHandle, req.Data)
	if err != nil {
		return &pb.RecordAppendResponse{Success: false, ErrorMessage: err.Error()}, nil
	}


	successChan := make(chan bool, len(req.SecondaryAddresses))

	for _, secAddr := range req.SecondaryAddresses {
		if secAddr == s.address {
			successChan <- true

			continue
		}

		go func(addr string) {
			successChan <- s.forwardMutation(addr, req.ChunkHandle, version, req.Data, offset)
		}(secAddr)
	}

	allSuccess := true
	for i := 0; i < len(req.SecondaryAddresses); i++ {
		if !<-successChan {
			allSuccess = false
		}
	}

	if !allSuccess {

		return &pb.RecordAppendResponse{
			Success:      false,
			ErrorMessage: "one or more secondaries failed to apply mutation",
		}, nil
	}

	return &pb.RecordAppendResponse{
		Success:        true,
		AppendedOffset: int32(offset),
	}, nil
}

func (s *Server) forwardMutation(addr, handle string, version int64, data []byte, offset int) bool {
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithTimeout(2*time.Second))
	if err != nil {
		log.Printf("Failed to dial secondary %s: %v", addr, err)
		return false
	}
	defer conn.Close()

	client := pb.NewChunkserverClient(conn)
	req := &pb.ApplyMutationRequest{
		ChunkHandle:  handle,
		ChunkVersion: version,
		Data:         data,
		Offset:       int32(offset),
	}

	resp, err := client.ApplyMutation(context.Background(), req)
	if err != nil {
		log.Printf("ApplyMutation to %s failed: %v", addr, err)
		return false
	}
	if !resp.Success {
		log.Printf("ApplyMutation to %s returned false: %s", addr, resp.ErrorMessage)
		return false
	}
	return true
}

func (s *Server) ApplyMutation(ctx context.Context, req *pb.ApplyMutationRequest) (*pb.ApplyMutationResponse, error) {
	localVersion, exists := s.storage.GetVersion(req.ChunkHandle)
	if !exists {

		s.storage.SetVersion(req.ChunkHandle, req.ChunkVersion)
		localVersion = req.ChunkVersion
	} else if localVersion < req.ChunkVersion {
		s.storage.SetVersion(req.ChunkHandle, req.ChunkVersion)
		localVersion = req.ChunkVersion
	}

	if localVersion > req.ChunkVersion {
		return &pb.ApplyMutationResponse{Success: false, ErrorMessage: "primary has older version?"}, nil
	}


	err := s.storage.WriteAt(req.ChunkHandle, req.Data, int(req.Offset))
	if err != nil {
		return &pb.ApplyMutationResponse{Success: false, ErrorMessage: err.Error()}, nil
	}

	return &pb.ApplyMutationResponse{Success: true}, nil
}


func (s *Server) CloneChunk(ctx context.Context, req *pb.CloneChunkRequest) (*pb.CloneChunkResponse, error) {
	version, exists := s.storage.GetVersion(req.ChunkHandle)
	if !exists {
		return nil, fmt.Errorf("chunk not found")
	}


	data, _, err := s.storage.Read(req.ChunkHandle, 0, 64*1024*1024)
	if err != nil {
		return nil, err
	}

	return &pb.CloneChunkResponse{
		Data:         data,
		ChunkVersion: version,
	}, nil
}

func StartChunkserver(address, dataDir, masterAddr string) {
	storage, err := NewStorage(dataDir)
	if err != nil {
		log.Fatalf("failed to init storage: %v", err)
	}

	lis, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	srv := NewServer(address, storage)


	go srv.heartbeatLoop(masterAddr)

	grpcServer := grpc.NewServer()
	pb.RegisterChunkserverServer(grpcServer, srv)
	log.Printf("Chunkserver listening at %v", lis.Addr())
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
