package client

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/hsce/tinygfs/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Client provides the GFS file operations to applications.
type Client struct {
	masterAddr string


	cacheMu sync.RWMutex
	cache   map[string]*pb.GetChunkLocationResponse


	connMu sync.Mutex
	conns  map[string]*grpc.ClientConn
}

func NewClient(masterAddr string) *Client {
	return &Client{
		masterAddr: masterAddr,
		cache:      make(map[string]*pb.GetChunkLocationResponse),
		conns:      make(map[string]*grpc.ClientConn),
	}
}

// Create creates an empty file.
func (c *Client) Create(filePath string) error {
	conn, err := grpc.Dial(c.masterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := pb.NewMasterClient(conn)
	resp, err := client.CreateFile(context.Background(), &pb.CreateFileRequest{FilePath: filePath})
	if err != nil {
		return err
	}
	if !resp.Success {
		return fmt.Errorf("create failed: %s", resp.ErrorMessage)
	}
	return nil
}

// Append appends data to the end of a file.
func (c *Client) Append(filePath string, data []byte) (int, error) {

	for attempts := 0; attempts < 5; attempts++ {
		loc, err := c.getLastChunkLocationCached(filePath)
		if err != nil {
			return 0, err
		}

		conn, err := c.getChunkserverConn(loc.PrimaryAddress)
		if err != nil {

			c.invalidateCache("last", filePath)
			time.Sleep(3 * time.Second)
			continue
		}

		client := pb.NewChunkserverClient(conn)
		req := &pb.RecordAppendRequest{
			ChunkHandle:        loc.ChunkHandle,
			Data:               data,
			SecondaryAddresses: loc.ReplicaAddresses,
			ChunkVersion:       loc.ChunkVersion,
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.RecordAppend(ctx, req)
		cancel()

		if err != nil || !resp.Success {
			log.Printf("Append failed (err=%v, success=%v). Invalidating cache and retrying.", err, resp != nil && resp.Success)
			c.invalidateCache("last", filePath)
			time.Sleep(3 * time.Second)
			continue
		}

		return int(resp.AppendedOffset), nil
	}

	return 0, fmt.Errorf("append failed after 3 attempts")
}

// Read reads data from a specific offset.
func (c *Client) Read(filePath string, offset, length int) ([]byte, error) {
	chunkSize := 64 * 1024 * 1024
	chunkIndex := offset / chunkSize
	chunkOffset := offset % chunkSize


	if chunkOffset+length > chunkSize {
		length = chunkSize - chunkOffset
	}

	for attempts := 0; attempts < 5; attempts++ {
		loc, err := c.getChunkLocationCached(filePath, chunkIndex)
		if err != nil {
			return nil, err
		}


		if len(loc.ReplicaAddresses) == 0 {
			c.invalidateCache(fmt.Sprintf("%d", chunkIndex), filePath)
			time.Sleep(3 * time.Second)
			continue
		}
		replicaAddr := loc.ReplicaAddresses[0]

		conn, err := c.getChunkserverConn(replicaAddr)
		if err != nil {
			c.invalidateCache(fmt.Sprintf("%d", chunkIndex), filePath)
			time.Sleep(3 * time.Second)
			continue
		}

		client := pb.NewChunkserverClient(conn)
		req := &pb.ReadChunkRequest{
			ChunkHandle: loc.ChunkHandle,
			Offset:      int32(chunkOffset),
			Length:      int32(length),
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		resp, err := client.ReadChunk(ctx, req)
		cancel()

		if err != nil {
			log.Printf("Read failed: %v. Invalidating cache and retrying.", err)
			c.invalidateCache(fmt.Sprintf("%d", chunkIndex), filePath)
			time.Sleep(3 * time.Second)
			continue
		}

		return resp.Data, nil
	}

	return nil, fmt.Errorf("read failed after 3 attempts")
}

func (c *Client) cacheKey(prefix, filePath string) string {
	return fmt.Sprintf("%s:%s", filePath, prefix)
}

func (c *Client) invalidateCache(prefix, filePath string) {
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	delete(c.cache, c.cacheKey(prefix, filePath))
}

func (c *Client) getLastChunkLocationCached(filePath string) (*pb.GetLastChunkLocationResponse, error) {
	key := c.cacheKey("last", filePath)

	c.cacheMu.RLock()
	loc, ok := c.cache[key]
	c.cacheMu.RUnlock()

	if ok {

		return &pb.GetLastChunkLocationResponse{
			ChunkHandle:      loc.ChunkHandle,
			ChunkVersion:     loc.ChunkVersion,
			PrimaryAddress:   loc.PrimaryAddress,
			ReplicaAddresses: loc.ReplicaAddresses,
		}, nil
	}


	conn, err := grpc.Dial(c.masterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := pb.NewMasterClient(conn)
	resp, err := client.GetLastChunkLocation(context.Background(), &pb.GetLastChunkLocationRequest{FilePath: filePath})
	if err != nil {
		return nil, err
	}

	c.cacheMu.Lock()
	c.cache[key] = &pb.GetChunkLocationResponse{
		ChunkHandle:      resp.ChunkHandle,
		ChunkVersion:     resp.ChunkVersion,
		PrimaryAddress:   resp.PrimaryAddress,
		ReplicaAddresses: resp.ReplicaAddresses,
	}
	c.cacheMu.Unlock()

	return resp, nil
}

func (c *Client) getChunkLocationCached(filePath string, index int) (*pb.GetChunkLocationResponse, error) {
	key := c.cacheKey(fmt.Sprintf("%d", index), filePath)

	c.cacheMu.RLock()
	loc, ok := c.cache[key]
	c.cacheMu.RUnlock()

	if ok {
		return loc, nil
	}

	conn, err := grpc.Dial(c.masterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := pb.NewMasterClient(conn)
	resp, err := client.GetChunkLocation(context.Background(), &pb.GetChunkLocationRequest{
		FilePath:   filePath,
		ChunkIndex: int32(index),
	})
	if err != nil {
		return nil, err
	}

	c.cacheMu.Lock()
	c.cache[key] = resp
	c.cacheMu.Unlock()

	return resp, nil
}

func (c *Client) getChunkserverConn(addr string) (*grpc.ClientConn, error) {
	c.connMu.Lock()
	defer c.connMu.Unlock()

	if conn, ok := c.conns[addr]; ok {
		return conn, nil
	}

	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	c.conns[addr] = conn
	return conn, nil
}
