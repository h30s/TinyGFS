package chunkserver

import (
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"sync"
)

// Storage handles the local disk operations for chunks.
type Storage struct {
	mu      sync.RWMutex
	dataDir string


	versions map[string]int64
}

func NewStorage(dataDir string) (*Storage, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, err
	}
	return &Storage{
		dataDir:  dataDir,
		versions: make(map[string]int64),
	}, nil
}

func (s *Storage) chunkPath(handle string) string {
	return filepath.Join(s.dataDir, handle)
}

func (s *Storage) Read(handle string, offset int, length int) ([]byte, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	path := s.chunkPath(handle)
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, fmt.Errorf("chunk not found: %s", handle)
		}
		return nil, false, err
	}
	defer file.Close()

	stat, err := file.Stat()
	if err != nil {
		return nil, false, err
	}

	if int64(offset) >= stat.Size() {
		return nil, true, nil // EOF
	}


	if int64(offset+length) > stat.Size() {
		length = int(stat.Size() - int64(offset))
	}

	buf := make([]byte, length)
	_, err = file.ReadAt(buf, int64(offset))
	if err != nil {
		return nil, false, err
	}

	return buf, false, nil
}

// Append appends data to the chunk and returns the offset it was written at.
func (s *Storage) Append(handle string, data []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	path := s.chunkPath(handle)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return 0, err
	}
	defer file.Close()

	stat, err := file.Stat()
	if err != nil {
		return 0, err
	}

	offset := int(stat.Size())
	_, err = file.Write(data)
	if err != nil {
		return 0, err
	}

	return offset, nil
}

// WriteAt writes data at a specific offset.
func (s *Storage) WriteAt(handle string, data []byte, offset int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	path := s.chunkPath(handle)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	defer file.Close()

	_, err = file.WriteAt(data, int64(offset))
	return err
}

func (s *Storage) SaveChunk(handle string, version int64, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	path := s.chunkPath(handle)
	if err := ioutil.WriteFile(path, data, 0644); err != nil {
		return err
	}
	s.versions[handle] = version
	return nil
}

func (s *Storage) SetVersion(handle string, version int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.versions[handle] = version
}

func (s *Storage) GetVersion(handle string) (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	version, ok := s.versions[handle]
	return version, ok
}

// GetAllChunks returns a map of handle -> version for all local chunks.
func (s *Storage) GetAllChunks() map[string]int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()


	copy := make(map[string]int64)
	for handle, version := range s.versions {
		copy[handle] = version
	}
	return copy
}
