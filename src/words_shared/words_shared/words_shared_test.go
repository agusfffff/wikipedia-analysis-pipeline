package words_shared

import (
	"bytes"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func splitWordsBatch(t *testing.T, clientId string, origin int, isEOF bool, expected uint32, pairs ...inner.WordLanguagesPair) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeSplitWordsBatch(clientId, origin, pairs, isEOF, expected)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createWordsShared(
	t *testing.T,
	partitionID int,
	partitionsR int,
	splitWordsAmount int,
	resultsMiddleware *middlewaretest.FakeMiddleware,
) (*WordsShared, *middlewaretest.FakeMiddleware) {
	t.Helper()
	input := middlewaretest.New()
	cfg := WordsSharedConfig{
		PartitionID:        partitionID,
		PartitionsR:        partitionsR,
		SplitWordsAmount:   splitWordsAmount,
		SplitWordsExchange: "split_words",
		SplitWordsPrefix:   "q3",
		ResultsExchange:    "results",
	}
	ws := NewWordsShared(cfg, input, resultsMiddleware)
	return ws, input
}

func runWordsShared(t *testing.T, nodes []*WordsShared, inputs []*middlewaretest.FakeMiddleware) {
	t.Helper()
	var wg sync.WaitGroup
	for _, n := range nodes {
		wg.Add(1)
		go func(w *WordsShared) {
			defer wg.Done()
			if err := w.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(n)
	}

	t.Cleanup(func() {
		for _, input := range inputs {
			input.StopConsuming()
		}
		wg.Wait()
	})
}

// extractResults parses QueryResult messages from results exchange.
func extractResults(t *testing.T, sent []middlewaretest.Sent) (results []string, hasEnd bool) {
	t.Helper()
	for _, s := range sent {
		_, qid, isEnd, payload, err := inner.DeserializeQueryResult(&s.Msg)
		if err != nil {
			t.Fatalf("failed to deserialize query result: %v", err)
		}
		if qid != model.Query3 {
			t.Fatalf("expected Query3, got %v", qid)
		}
		if isEnd {
			hasEnd = true
			continue
		}
		buf := bytes.NewReader([]byte(payload))
		for buf.Len() > 0 {
			msgType, err := external.ReadMsgType(buf)
			if err != nil {
				t.Fatalf("failed to read msg type: %v", err)
			}
			if msgType != external.MsgResultQ3 {
				t.Fatalf("expected MsgResultQ3, got %v", msgType)
			}
			res, err := external.ReadResultQ3(buf)
			if err != nil {
				t.Fatalf("failed to read Q3 result: %v", err)
			}
			results = append(results, res.Word)
		}
	}
	return results, hasEnd
}

func TestWordsSharedEmitsMatchingWord(t *testing.T) {
	results := middlewaretest.New()
	ws, input := createWordsShared(t, 0, 1, 1, results)
	runWordsShared(t, []*WordsShared{ws}, []*middlewaretest.FakeMiddleware{input})

	// "paris" has ["en", "fr"], "cloud" only ["en"], "soleil" only ["fr"]
	input.Deliver(splitWordsBatch(t, "client1:123", 1, false, 0,
		inner.WordLanguagesPair{Word: "paris", Languages: []string{"en", "fr"}},
		inner.WordLanguagesPair{Word: "cloud", Languages: []string{"en"}},
		inner.WordLanguagesPair{Word: "soleil", Languages: []string{"fr"}},
	))
	// Duplicate "paris" in later batch
	input.Deliver(splitWordsBatch(t, "client1:123", 1, false, 0,
		inner.WordLanguagesPair{Word: "paris", Languages: []string{"en", "fr"}},
	))
	// EOF with expected = 2 data batches
	input.Deliver(splitWordsBatch(t, "client1:123", 1, true, 2))

	// Wait for 1 data result message + 1 isEnd EOF message = 2 messages
	sent := middlewaretest.WaitForSent(t, results, 2)
	words, hasEnd := extractResults(t, sent)

	if !hasEnd {
		t.Fatalf("expected isEnd = true")
	}
	if len(words) != 1 || words[0] != "paris" {
		t.Fatalf("expected exactly ['paris'], got %v", words)
	}
}

func TestWordsSharedEmitsWordMatchingAcrossBatches(t *testing.T) {
	results := middlewaretest.New()
	ws, input := createWordsShared(t, 0, 1, 1, results)
	runWordsShared(t, []*WordsShared{ws}, []*middlewaretest.FakeMiddleware{input})

	// Batch 1: "bridge" seen only in English
	input.Deliver(splitWordsBatch(t, "client1:123", 1, false, 0,
		inner.WordLanguagesPair{Word: "bridge", Languages: []string{"en"}},
	))
	// Batch 2: "bridge" seen in French
	input.Deliver(splitWordsBatch(t, "client1:123", 1, false, 0,
		inner.WordLanguagesPair{Word: "bridge", Languages: []string{"fr"}},
	))
	input.Deliver(splitWordsBatch(t, "client1:123", 1, true, 2))

	sent := middlewaretest.WaitForSent(t, results, 2)
	words, hasEnd := extractResults(t, sent)

	if !hasEnd {
		t.Fatalf("expected isEnd = true")
	}
	if len(words) != 1 || words[0] != "bridge" {
		t.Fatalf("expected ['bridge'], got %v", words)
	}
}

func TestWordsSharedMultiplePartitionsEachSendsItsEnd(t *testing.T) {
	results := middlewaretest.New()
	ws0, input0 := createWordsShared(t, 0, 2, 1, results)
	ws1, input1 := createWordsShared(t, 1, 2, 1, results)

	runWordsShared(t, []*WordsShared{ws0, ws1}, []*middlewaretest.FakeMiddleware{input0, input1})

	// Partition 0 gets "apple" [en, fr]
	input0.Deliver(splitWordsBatch(t, "client1:123", 1, false, 0,
		inner.WordLanguagesPair{Word: "apple", Languages: []string{"en", "fr"}},
	))
	input0.Deliver(splitWordsBatch(t, "client1:123", 1, true, 1))

	// Partition 1 gets "banana" [en, fr]
	input1.Deliver(splitWordsBatch(t, "client1:123", 1, false, 0,
		inner.WordLanguagesPair{Word: "banana", Languages: []string{"en", "fr"}},
	))
	input1.Deliver(splitWordsBatch(t, "client1:123", 1, true, 1))

	// Expected results:
	// - 1 data message from part 0 ("apple")
	// - 1 data message from part 1 ("banana")
	// - 1 EOF message from each partition
	// Total = 4 messages in results
	sent := middlewaretest.WaitForSent(t, results, 4)

	endCount := 0
	var allWords []string
	for _, s := range sent {
		_, _, isEnd, payload, err := inner.DeserializeQueryResult(&s.Msg)
		if err != nil {
			t.Fatalf("deserialize error: %v", err)
		}
		if isEnd {
			endCount++
		} else {
			buf := bytes.NewReader([]byte(payload))
			for buf.Len() > 0 {
				msgType, err := external.ReadMsgType(buf)
				if err != nil {
					t.Fatalf("read type error: %v", err)
				}
				if msgType != external.MsgResultQ3 {
					t.Fatalf("expected MsgResultQ3, got %v", msgType)
				}
				res, err := external.ReadResultQ3(buf)
				if err != nil {
					t.Fatalf("read error: %v", err)
				}
				allWords = append(allWords, res.Word)
			}
		}
	}

	if endCount != 2 {
		t.Fatalf("expected 2 EOF messages, got %d", endCount)
	}
	if len(allWords) != 2 {
		t.Fatalf("expected 2 words, got %v", allWords)
	}
}

func TestWordsSharedAbortDropsFilesAndIgnoresLateBatches(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("STATE_DIR", stateDir)

	results := middlewaretest.New()
	ws, input := createWordsShared(t, 0, 1, 1, results)
	runWordsShared(t, []*WordsShared{ws}, []*middlewaretest.FakeMiddleware{input})

	input.Deliver(splitWordsBatch(t, "c_abort", 1, false, 0,
		inner.WordLanguagesPair{Word: "paris", Languages: []string{"en", "fr"}},
	))
	time.Sleep(40 * time.Millisecond)

	abortMsg, _ := inner.SerializeClientAbort("c_abort")
	input.Deliver(*abortMsg)
	time.Sleep(40 * time.Millisecond)

	// Late batch after abort
	input.Deliver(splitWordsBatch(t, "c_abort", 1, false, 0,
		inner.WordLanguagesPair{Word: "lyon", Languages: []string{"en", "fr"}},
	))
	time.Sleep(40 * time.Millisecond)

	stateFiles, _ := filepath.Glob(filepath.Join(stateDir, "words_shared_0", "*", "state_*.bin"))
	recordFiles, _ := filepath.Glob(filepath.Join(stateDir, "words_shared_0", "*.bin"))
	if len(stateFiles) != 0 {
		t.Fatalf("expected 0 state files after abort, got %v", stateFiles)
	}
	for _, f := range recordFiles {
		if filepath.Base(f) != "aborted_clients.bin" && filepath.Base(f) != "finished_clients.bin" {
			t.Fatalf("unexpected per-client record file left on disk: %s", f)
		}
	}
	if len(results.GetSent()) != 0 {
		t.Fatalf("expected 0 results emitted after abort, got %d", len(results.GetSent()))
	}
}
