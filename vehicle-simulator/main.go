package main

import (
	"log"
	"os"
	"strings"

	"github.com/kevinrst/vehicle-simulator/fleet"
)

func main() {
	nodes := parseNodes(os.Getenv("INGESTION_NODES"))
	log.Printf("ingestion nodes: %v", nodes)

	f := fleet.NewFleet(1000, nodes)
	f.Start(10)

	select {}
}

// parseNodes splits a comma-separated "host:port,host:port" list.
func parseNodes(s string) []string {
	var nodes []string
	for _, n := range strings.Split(s, ",") {
		if n = strings.TrimSpace(n); n != "" {
			nodes = append(nodes, n)
		}
	}
	if len(nodes) == 0 {
		return []string{"localhost:50051"}
	}
	return nodes
}
