package words_shared

import (
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

// words_shared in another process, against RabbitMQ, killed for real
// (Process.Kill) at random moments and started again on the same dir.
// skipped when there is no broker at MIDDLEWARE_TEST_BROKER (default localhost)

const killBatches = 300

// the node the test kills: only runs as a child of TestKillRealProcess
func TestKillChild(t *testing.T) {
	if os.Getenv("KILL_DIR") == "" {
		t.Skip("only runs as a child of TestKillRealProcess")
	}
	port, _ := strconv.Atoi(os.Getenv("KILL_PORT"))
	conn := middleware.ConnSettings{Hostname: os.Getenv("KILL_HOST"), Port: port}
	input, err := middleware.CreateExchangeMiddleware(os.Getenv("KILL_INPUT"), []string{"1"}, conn)
	if err != nil {
		t.Fatal(err)
	}
	output, err := middleware.CreateExchangeMiddleware(os.Getenv("KILL_OUTPUT"), nil, conn)
	if err != nil {
		t.Fatal(err)
	}
	node, err := NewWordsShared(WordsSharedConfig{PartitionID: 0, PartitionsR: 1, ParserQuantity: 1, StateDir: os.Getenv("KILL_DIR")}, input, output)
	if err != nil {
		t.Fatal(err)
	}
	_ = node.Run()
}

func TestKillRealProcess(t *testing.T) {
	_, conn := middlewaretest.DialOrSkip(t, "MIDDLEWARE_TEST_BROKER", "amqp://guest:guest@localhost:5672/")
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	inputName, outputName := "killtest_in_"+suffix, "killtest_out_"+suffix
	t.Cleanup(func() {
		_ = middleware.DeleteQueueIfExists(inputName+".1", conn)
		_ = middleware.DeleteQueueIfExists(outputName+".c1", conn)
		_ = middleware.DeleteExchangeIfExists(inputName, conn)
		_ = middleware.DeleteExchangeIfExists(outputName, conn)
	})

	// the client's results queue, as the gateway declares it
	results, err := middleware.CreateExchangeMiddleware(outputName, []string{"c1"}, conn)
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var got []middlewaretest.Sent
	go func() {
		_ = results.StartConsuming(func(msg middleware.Message, ack, _ func()) {
			mu.Lock()
			got = append(got, middlewaretest.Sent{Msg: msg})
			mu.Unlock()
			ack()
		})
	}()
	defer results.StopConsuming()

	input, err := middleware.CreateExchangeMiddleware(inputName, []string{"1"}, conn)
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	for k := uint32(1); k <= killBatches; k++ {
		// w<k> in en here and in fr in the next batch: it only matches across batches
		pairs := []inner.WordLanguagesPair{pair(fmt.Sprintf("w%03d", k), "en")}
		if k > 1 {
			pairs = append(pairs, pair(fmt.Sprintf("w%03d", k-1), "fr"))
		}
		if err := input.SendWithKey(batch(t, "c1", k, pairs...), "1"); err != nil {
			t.Fatal(err)
		}
	}
	if err := input.SendWithKey(parsedEOF(t, "c1", 1, killBatches), "1"); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	start := func() *exec.Cmd {
		cmd := exec.Command(os.Args[0], "-test.run=^TestKillChild$")
		cmd.Env = append(os.Environ(), "KILL_DIR="+dir, "KILL_HOST="+conn.Hostname,
			"KILL_PORT="+strconv.Itoa(conn.Port), "KILL_INPUT="+inputName, "KILL_OUTPUT="+outputName)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	ended := func() bool {
		mu.Lock()
		defer mu.Unlock()
		_, ends := clientView(t, got)
		return ends > 0
	}

	for kill := 0; kill < 10 && !ended(); kill++ {
		cmd := start()
		time.Sleep(time.Duration(50+rand.Intn(400)) * time.Millisecond)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}
	cmd := start() // the last one is left to finish
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	for deadline := time.Now().Add(60 * time.Second); !ended(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the query never ended")
		}
	}

	time.Sleep(200 * time.Millisecond) // anything still in flight
	mu.Lock()
	defer mu.Unlock()
	words, _ := clientView(t, got)
	if len(words) != killBatches-1 { // the last word never gets its fr
		t.Fatalf("client got %d words, want %d", len(words), killBatches-1)
	}
	for i, word := range words {
		if want := fmt.Sprintf("w%03d", i+1); word != want {
			t.Fatalf("word %d is %s, want %s (lost or repeated)", i, word, want)
		}
	}
}
