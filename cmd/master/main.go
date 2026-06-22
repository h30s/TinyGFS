package main

import (
	"flag"
	"github.com/hsce/tinygfs/master"
)

func main() {
	port := flag.Int("port", 8080, "The master server port")
	flag.Parse()
	master.StartMaster(*port)
}
