package parser

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
)

func crashInput(t *testing.T) []middleware.Message {
	return []middleware.Message{
		batch(t, "c1", 1, onlyQ1),       // results_q1 replica 1
		batch(t, "c1", 2, onlyQ1),       // results_q1 replica 2
		batch(t, "c1", 3, onlyAbstract), // no Q1
		gatewayEOF(t, "c1", 3),
	}
}

// processes msgs with 2 results_q1 replicas and 2 Q3 and Q4 partitions; when a message fails, or after
// message dieAt, the parser dies and comes back on the same dir, and the
// message is delivered again. cut: it died in the middle of writing its last
// record, and dies once more after the redelivery so the rest is read back
// from that log
func runWithCrash(t *testing.T, msgs []middleware.Message, q1, wordsShared, top20 middleware.Middleware, dieAt int, cut bool) {
	t.Helper()
	dir := t.TempDir()
	open := func() *Parser {
		finals := Finals{
			ResultsQ2:     middlewaretest.New(),
			WordsSharedQ3: Partitions{EOFExchange: wordsShared, Keys: []string{"q3_0", "q3_1"}},
			Top20Q4:       Partitions{EOFExchange: top20, Keys: []string{"top20_1", "top20_2"}},
		}
		p, err := New([ClassCount]middleware.Middleware{q1, middlewaretest.New(), middlewaretest.New()}, finals, dir, 1, 1, 2, 1)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		return p
	}
	p := open()
	defer func() { _ = p.log.Close() }()

	for i, msg := range msgs {
		if err := p.process(msg); err == nil && i != dieAt {
			continue
		}
		_ = p.log.Close()
		if cut {
			cutLastByte(dir)
		}
		p = open()
		if err := p.process(msg); err != nil {
			t.Fatalf("redelivery of message %d: %v", i, err)
		}
		if cut {
			_ = p.log.Close()
			p = open()
		}
	}
}

func cutLastByte(dir string) {
	logs, _ := filepath.Glob(filepath.Join(dir, "client_record_*.bin"))
	for _, path := range logs {
		if info, err := os.Stat(path); err == nil && info.Size() > 0 {
			_ = os.Truncate(path, info.Size()-1)
		}
	}
}

// what results_q1 keeps (it drops repeated k and repeated ParsedEOF): k 1 in
// replica 1, k 2 in replica 2, and a ParsedEOF of 1 for each
func checkQ1(t *testing.T, q1 *middlewaretest.FakeMiddleware) {
	t.Helper()
	batches := map[uint32]string{}
	eofs := map[string]uint32{}
	for _, s := range q1.GetSent() {
		switch inner.MessageType(&s.Msg) {
		case inner.MsgParsedArticlesBatch:
			_, _, k, _, _, _ := inner.DeserializeParsedArticlesBatchWithSeq(&s.Msg)
			if replica, seen := batches[k]; seen && replica != s.Key {
				t.Fatalf("k %d sent to replicas %s and %s", k, replica, s.Key)
			}
			batches[k] = s.Key
		case inner.MsgParsedEOF:
			_, _, n, _, _, _ := inner.DeserializeParsedEOF(&s.Msg)
			if previous, seen := eofs[s.Key]; seen && previous != n {
				t.Fatalf("replica %s got ParsedEOF %d and %d", s.Key, previous, n)
			}
			eofs[s.Key] = n
		}
	}
	if len(batches) != 2 || batches[1] != "1" || batches[2] != "2" {
		t.Errorf("Q1 batches = %v, want k 1 to replica 1 and k 2 to replica 2", batches)
	}
	if len(eofs) != 2 || eofs["1"] != 1 || eofs["2"] != 1 {
		t.Errorf("Q1 ParsedEOF = %v, want 1 for each replica", eofs)
	}
}

func TestCrashLosesAndRepeatsNothing(t *testing.T) {
	for n := 1; n <= 4; n++ { // 2 Q1 batches + 2 ParsedEOF
		t.Run(fmt.Sprintf("Q1 send %d does not reach the broker", n), func(t *testing.T) {
			q1 := middlewaretest.New()
			q1.FailSendAt(n)
			runWithCrash(t, crashInput(t), q1, middlewaretest.New(), middlewaretest.New(), -1, false)
			checkQ1(t, q1)
		})
		t.Run(fmt.Sprintf("dies after Q1 send %d", n), func(t *testing.T) {
			q1 := middlewaretest.New()
			q1.FailAfterSendAt(n)
			runWithCrash(t, crashInput(t), q1, middlewaretest.New(), middlewaretest.New(), -1, false)
			checkQ1(t, q1)
		})
	}
	for i := range crashInput(t) {
		t.Run(fmt.Sprintf("dies before acking message %d", i), func(t *testing.T) {
			q1 := middlewaretest.New()
			runWithCrash(t, crashInput(t), q1, middlewaretest.New(), middlewaretest.New(), i, false)
			checkQ1(t, q1)
		})
		t.Run(fmt.Sprintf("dies writing the record of message %d", i), func(t *testing.T) {
			q1 := middlewaretest.New()
			runWithCrash(t, crashInput(t), q1, middlewaretest.New(), middlewaretest.New(), i, true)
			checkQ1(t, q1)
		})
	}
}

// what words_shared and top20_reducer keep (they drop repeated ParsedEOF): one
// ParsedEOF per partition with the abstract total (k 3)
func checkPartitions(t *testing.T, out *middlewaretest.FakeMiddleware, first, second string) {
	t.Helper()
	eofs := map[string]uint32{}
	for _, s := range out.GetSent() {
		_, _, _, _, n, err := inner.DeserializeParsedEOF(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing ParsedEOF: %v", err)
		}
		if previous, seen := eofs[s.Key]; seen && previous != n {
			t.Fatalf("partition %s got ParsedEOF %d and %d", s.Key, previous, n)
		}
		eofs[s.Key] = n
	}
	if len(eofs) != 2 || eofs[first] != 1 || eofs[second] != 1 {
		t.Errorf("ParsedEOF = %v, want abstract = 1 for %s and %s", eofs, first, second)
	}
}

func checkQ3(t *testing.T, wordsShared *middlewaretest.FakeMiddleware) {
	t.Helper()
	checkPartitions(t, wordsShared, "q3_0", "q3_1")
}

func checkQ4(t *testing.T, top20 *middlewaretest.FakeMiddleware) {
	t.Helper()
	checkPartitions(t, top20, "top20_1", "top20_2")
}

func TestCrashSendsEachQ3PartitionItsCount(t *testing.T) {
	for n := 1; n <= 2; n++ { // one ParsedEOF per partition
		t.Run(fmt.Sprintf("Q3 send %d does not reach the broker", n), func(t *testing.T) {
			wordsShared := middlewaretest.New()
			wordsShared.FailSendAt(n)
			runWithCrash(t, crashInput(t), middlewaretest.New(), wordsShared, middlewaretest.New(), -1, false)
			checkQ3(t, wordsShared)
		})
		t.Run(fmt.Sprintf("dies after Q3 send %d", n), func(t *testing.T) {
			wordsShared := middlewaretest.New()
			wordsShared.FailAfterSendAt(n)
			runWithCrash(t, crashInput(t), middlewaretest.New(), wordsShared, middlewaretest.New(), -1, false)
			checkQ3(t, wordsShared)
		})
	}
	for i := range crashInput(t) {
		t.Run(fmt.Sprintf("dies before acking message %d", i), func(t *testing.T) {
			wordsShared := middlewaretest.New()
			runWithCrash(t, crashInput(t), middlewaretest.New(), wordsShared, middlewaretest.New(), i, false)
			checkQ3(t, wordsShared)
		})
		t.Run(fmt.Sprintf("dies writing the record of message %d", i), func(t *testing.T) {
			wordsShared := middlewaretest.New()
			runWithCrash(t, crashInput(t), middlewaretest.New(), wordsShared, middlewaretest.New(), i, true)
			checkQ3(t, wordsShared)
		})
	}
}

func TestCrashSendsEachTop20PartitionItsCount(t *testing.T) {
	for n := 1; n <= 2; n++ { // one ParsedEOF per partition
		t.Run(fmt.Sprintf("Q4 send %d does not reach the broker", n), func(t *testing.T) {
			top20 := middlewaretest.New()
			top20.FailSendAt(n)
			runWithCrash(t, crashInput(t), middlewaretest.New(), middlewaretest.New(), top20, -1, false)
			checkQ4(t, top20)
		})
		t.Run(fmt.Sprintf("dies after Q4 send %d", n), func(t *testing.T) {
			top20 := middlewaretest.New()
			top20.FailAfterSendAt(n)
			runWithCrash(t, crashInput(t), middlewaretest.New(), middlewaretest.New(), top20, -1, false)
			checkQ4(t, top20)
		})
	}
	for i := range crashInput(t) {
		t.Run(fmt.Sprintf("dies before acking message %d", i), func(t *testing.T) {
			top20 := middlewaretest.New()
			runWithCrash(t, crashInput(t), middlewaretest.New(), middlewaretest.New(), top20, i, false)
			checkQ4(t, top20)
		})
		t.Run(fmt.Sprintf("dies writing the record of message %d", i), func(t *testing.T) {
			top20 := middlewaretest.New()
			runWithCrash(t, crashInput(t), middlewaretest.New(), middlewaretest.New(), top20, i, true)
			checkQ4(t, top20)
		})
	}
}
