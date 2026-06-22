package main

import (
	"flag"
	"github.com/hsce/tinygfs/chunkserver"
)

func main() {
	address := flag.String("address", ":8081", "The chunkserver address to listen on")
	dataDir := flag.String("data", "/tmp/chunkserver", "The directory to store chunks")
	masterAddr := flag.String("master", "localhost:8080", "The master server address")
	flag.Parse()

	chunkserver.StartChunkserver(*address, *dataDir, *masterAddr)
}
