package main

import (
	"log"
	"os"

	"github.com/RedHatInsights/floorist/internal/exporter"
)

func main() {
	cfg, err := exporter.LoadConfig()
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if err := exporter.Run(cfg, os.Getenv("FLOORPLAN_FILE")); err != nil {
		log.Fatalf("run: %v", err)
	}
}
