// parser_batches reads a dataset the way the client does (batches of
// -batch articles) and reports how many batches the parser would publish
// with data on each path (Q1, bio, abstract). No RabbitMQ or other node is
// involved: only the parser's classification.
//
// Usage: go run ./test/parser_batches [-batch 500] <dataset dir or file>
package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	batchSize := flag.Int("batch", 500, "articles per batch, same as the client's BATCH_SIZE")
	flag.Parse()
	if flag.NArg() != 1 || *batchSize <= 0 {
		fmt.Fprintln(os.Stderr, "usage: parser_batches [-batch 500] <dataset dir or file>")
		os.Exit(2)
	}

	reader, err := NewDatasetReader(flag.Arg(0))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer reader.Close()

	totals, err := countBatches(reader, *batchSize)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	fmt.Printf("batches: %d (batch size %d)\n", totals.Batches, *batchSize)
	printPath("q1", totals.Q1, totals.Batches)
	printPath("bio", totals.Bio, totals.Batches)
	printPath("abstract", totals.Abstract, totals.Batches)
}

func printPath(name string, withData, total int) {
	fmt.Printf("%-9s with data: %d, empty: %d (%.2f%%)\n", name+":", withData, total-withData, percent(total-withData, total))
}

func percent(part, total int) float64 {
	if total == 0 {
		return 0
	}
	return 100 * float64(part) / float64(total)
}
