package q2

import (
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

// results_q2 in another process, against RabbitMQ, killed for real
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
	node, err := New(input, output, os.Getenv("KILL_DIR"), 1, 1, 1)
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
		if err := input.SendWithKey(batch(t, "c1", k, fmt.Sprintf("u%03d", k)), "1"); err != nil {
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
	urls, _ := clientView(t, got)
	if len(urls) != killBatches {
		t.Fatalf("client got %d results, want %d", len(urls), killBatches)
	}
	for i, url := range urls {
		if want := fmt.Sprintf("u%03d", i+1); url != want {
			t.Fatalf("result %d is %s, want %s (lost or repeated)", i, url, want)
		}
	}
}
