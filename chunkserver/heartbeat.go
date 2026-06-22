package chunkserver

import (
	"context"
	"log"
	"time"

	"github.com/hsce/tinygfs/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func (s *Server) heartbeatLoop(masterAddr string) {
	// Wait a moment for master to be ready
	time.Sleep(1 * time.Second)

	for {
		s.sendHeartbeat(masterAddr)
		time.Sleep(3 * time.Second) // Heartbeat every 3 seconds
	}
}

func (s *Server) sendHeartbeat(masterAddr string) {
	conn, err := grpc.Dial(masterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithTimeout(2*time.Second))
	if err != nil {
		log.Printf("Heartbeat: could not connect to master %s: %v", masterAddr, err)
		return
	}
	defer conn.Close()

	client := pb.NewMasterClient(conn)

	// Gather all local chunks
	chunks := s.storage.GetAllChunks()
	var chunkInfos []*pb.ChunkInfo
	for handle, version := range chunks {
		chunkInfos = append(chunkInfos, &pb.ChunkInfo{
			ChunkHandle:  handle,
			ChunkVersion: version,
		})
	}

	req := &pb.HeartbeatRequest{
		ChunkserverAddress: s.address,
		Chunks:             chunkInfos,
	}

	resp, err := client.Heartbeat(context.Background(), req)
	if err != nil {
		log.Printf("Heartbeat to master failed: %v", err)
		return
	}


	for _, cmd := range resp.CloneCommands {
		go s.executeCloneCommand(cmd)
	}
}

func (s *Server) executeCloneCommand(cmd *pb.CloneCommand) {
	log.Printf("Executing clone command: pull chunk %s from %s", cmd.ChunkHandle, cmd.SourceAddress)

	conn, err := grpc.Dial(cmd.SourceAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Printf("Clone failed: could not connect to source %s: %v", cmd.SourceAddress, err)
		return
	}
	defer conn.Close()

	client := pb.NewChunkserverClient(conn)
	resp, err := client.CloneChunk(context.Background(), &pb.CloneChunkRequest{ChunkHandle: cmd.ChunkHandle})
	if err != nil {
		log.Printf("Clone failed: CloneChunk RPC error: %v", err)
		return
	}

	err = s.storage.SaveChunk(cmd.ChunkHandle, resp.ChunkVersion, resp.Data)
	if err != nil {
		log.Printf("Clone failed: could not save to disk: %v", err)
		return
	}

	log.Printf("Successfully cloned chunk %s (version %d)", cmd.ChunkHandle, resp.ChunkVersion)
}
