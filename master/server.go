package master

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/hsce/tinygfs/pb"
	"google.golang.org/grpc"
)


const ChunkSizeBytes = 64 * 1024 * 1024
const ReplicationFactor = 3
const HeartbeatTimeout = 10 * time.Second
const LeaseDuration = 60 * time.Second

// ChunkMetadata tracks the state of a single chunk in the cluster.
type ChunkMetadata struct {
	Handle      string
	Version     int64
	Replicas    map[string]time.Time // chunkserver address -> last seen time
	Primary     string
	LeaseExpiry time.Time
}

// MasterServer implements the pb.Master gRPC service.
type MasterServer struct {
	pb.UnimplementedMasterServer

	mu sync.Mutex


	namespace map[string][]string


	chunks map[string]*ChunkMetadata


	chunkservers map[string]time.Time
}

func NewMasterServer() *MasterServer {
	m := &MasterServer{
		namespace:    make(map[string][]string),
		chunks:       make(map[string]*ChunkMetadata),
		chunkservers: make(map[string]time.Time),
	}

	go m.monitorCluster()
	return m
}

func (m *MasterServer) CreateFile(ctx context.Context, req *pb.CreateFileRequest) (*pb.CreateFileResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.namespace[req.FilePath]; exists {
		return &pb.CreateFileResponse{Success: false, ErrorMessage: "file already exists"}, nil
	}

	m.namespace[req.FilePath] = []string{}
	log.Printf("Created file: %s", req.FilePath)
	return &pb.CreateFileResponse{Success: true}, nil
}

func (m *MasterServer) GetChunkLocation(ctx context.Context, req *pb.GetChunkLocationRequest) (*pb.GetChunkLocationResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	handles, exists := m.namespace[req.FilePath]
	if !exists {
		return nil, fmt.Errorf("file not found: %s", req.FilePath)
	}

	if req.ChunkIndex < 0 || int(req.ChunkIndex) >= len(handles) {
		return nil, fmt.Errorf("chunk index out of bounds")
	}

	handle := handles[req.ChunkIndex]
	meta := m.chunks[handle]


	m.ensureLeaseLocked(meta)

	return &pb.GetChunkLocationResponse{
		ChunkHandle:      meta.Handle,
		ChunkVersion:     meta.Version,
		PrimaryAddress:   meta.Primary,
		ReplicaAddresses: m.getActiveReplicasLocked(meta),
	}, nil
}

func (m *MasterServer) GetLastChunkLocation(ctx context.Context, req *pb.GetLastChunkLocationRequest) (*pb.GetLastChunkLocationResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	handles, exists := m.namespace[req.FilePath]
	if !exists {
		return nil, fmt.Errorf("file not found: %s", req.FilePath)
	}

	var handle string
	var meta *ChunkMetadata

	if len(handles) == 0 {

		handle, meta = m.createNewChunkLocked()
		m.namespace[req.FilePath] = append(m.namespace[req.FilePath], handle)
	} else {

		handle = handles[len(handles)-1]
		meta = m.chunks[handle]
	}

	m.ensureLeaseLocked(meta)

	return &pb.GetLastChunkLocationResponse{
		ChunkHandle:      meta.Handle,
		ChunkVersion:     meta.Version,
		PrimaryAddress:   meta.Primary,
		ReplicaAddresses: m.getActiveReplicasLocked(meta),
	}, nil
}

// Heartbeat handles chunkserver check-ins and chunk reports.
func (m *MasterServer) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	serverAddr := req.ChunkserverAddress
	now := time.Now()
	m.chunkservers[serverAddr] = now


	for _, ci := range req.Chunks {
		meta, exists := m.chunks[ci.ChunkHandle]
		if !exists {

			continue
		}

		if ci.ChunkVersion < meta.Version {

			continue
		}


		meta.Replicas[serverAddr] = now
	}


	var commands []*pb.CloneCommand


	for handle, meta := range m.chunks {
		activeCount := len(m.getActiveReplicasLocked(meta))
		if activeCount > 0 && activeCount < ReplicationFactor {

			if _, hasIt := meta.Replicas[serverAddr]; !hasIt {

				source := m.getActiveReplicasLocked(meta)[0]
				commands = append(commands, &pb.CloneCommand{
					ChunkHandle:   handle,
					SourceAddress: source,
					ChunkVersion:  meta.Version,
				})

				meta.Replicas[serverAddr] = now
			}
		}
	}

	return &pb.HeartbeatResponse{CloneCommands: commands}, nil
}

// createNewChunkLocked creates a new chunk and picks initial locations.
func (m *MasterServer) createNewChunkLocked() (string, *ChunkMetadata) {
	handle := uuid.New().String()
	meta := &ChunkMetadata{
		Handle:   handle,
		Version:  1,
		Replicas: make(map[string]time.Time),
	}
	m.chunks[handle] = meta


	activeServers := m.getActiveChunkserversLocked()
	for i := 0; i < ReplicationFactor && i < len(activeServers); i++ {
		meta.Replicas[activeServers[i]] = time.Now()
	}

	return handle, meta
}

// ensureLeaseLocked checks if a chunk has a valid primary, and grants a new lease if not.
func (m *MasterServer) ensureLeaseLocked(meta *ChunkMetadata) {
	now := time.Now()


	primaryIsAlive := false
	if meta.Primary != "" {
		if lastSeen, ok := m.chunkservers[meta.Primary]; ok && now.Sub(lastSeen) < HeartbeatTimeout {
			primaryIsAlive = true
		}
	}

	if primaryIsAlive && now.Before(meta.LeaseExpiry) {

		return
	}


	active := m.getActiveReplicasLocked(meta)
	if len(active) == 0 {
		return // No active replicas available to take the lease
	}

	meta.Version++
	meta.Primary = active[0]
	meta.LeaseExpiry = now.Add(LeaseDuration)
	log.Printf("Granted new lease for chunk %s to %s (v%d)", meta.Handle, meta.Primary, meta.Version)
}

func (m *MasterServer) getActiveChunkserversLocked() []string {
	var active []string
	now := time.Now()
	for addr, lastSeen := range m.chunkservers {
		if now.Sub(lastSeen) < HeartbeatTimeout {
			active = append(active, addr)
		}
	}
	return active
}

func (m *MasterServer) getActiveReplicasLocked(meta *ChunkMetadata) []string {
	var active []string
	now := time.Now()
	for addr, lastSeen := range meta.Replicas {

		serverLastSeen, ok := m.chunkservers[addr]
		if ok && now.Sub(serverLastSeen) < HeartbeatTimeout && now.Sub(lastSeen) < HeartbeatTimeout {
			active = append(active, addr)
		}
	}
	return active
}

// monitorCluster periodically checks for dead chunkservers.
func (m *MasterServer) monitorCluster() {
	ticker := time.NewTicker(2 * time.Second)
	for range ticker.C {
		m.mu.Lock()
		now := time.Now()
		for addr, lastSeen := range m.chunkservers {
			if now.Sub(lastSeen) >= HeartbeatTimeout {
				log.Printf("Chunkserver %s is considered DEAD (no heartbeat for %v)", addr, now.Sub(lastSeen))
				delete(m.chunkservers, addr)
			}
		}
		m.mu.Unlock()
	}
}

func StartMaster(port int) {
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	s := grpc.NewServer()
	pb.RegisterMasterServer(s, NewMasterServer())
	log.Printf("Master server listening at %v", lis.Addr())
	if err := s.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
