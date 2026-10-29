package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	cfg := loadConfig()
	log.Printf("[Client] Starting ingestion. DataDir=%s, BatchSize=%d", cfg.DataDir, cfg.BatchSize)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	reader, err := NewDatasetReader(cfg.DataDir)
	if err != nil {
		log.Fatalf("[Client] Failed to initialize dataset reader for %s: %v", cfg.DataDir, err)
	}
	defer reader.Close()

	client := NewClient(cfg, reader)

	if err := client.SendDataset(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			log.Println("[Client] Ingestion interrupted by termination signal. Exiting.")
			return
		}
		log.Fatalf("[Client] Dataset streaming failed: %v", err)
	}

	log.Println("[Client] Ingestion completed successfully.")
}
