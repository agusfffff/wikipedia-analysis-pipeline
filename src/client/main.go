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
	log.Printf("[Client] Starting client service. DataDir=%s, OutputDir=%s, BatchSize=%d", cfg.DataDir, cfg.OutputDir, cfg.BatchSize)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	reader, err := NewDatasetReader(cfg.DataDir)
	if err != nil {
		log.Fatalf("[Client] Failed to initialize dataset reader for %s: %v", cfg.DataDir, err)
	}
	defer reader.Close()

	writer, err := NewResultWriter(cfg.OutputDir)
	if err != nil {
		log.Fatalf("[Client] Failed to initialize result writer for %s: %v", cfg.OutputDir, err)
	}
	defer writer.Close()

	client := NewClient(cfg, reader, writer)

	if err := client.Run(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			log.Println("[Client] Client execution interrupted by termination signal. Exiting.")
			return
		}
		log.Fatalf("[Client] Client execution failed: %v", err)
	}

	log.Printf("[Client] Client execution completed successfully. All results saved in %s", cfg.OutputDir)
}
