package sum

import (
	"fmt"
	"sync"
	"testing"
	"time"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
)

type fakeMiddleware struct {
	deliveries  chan middleware.Message
	sent        []sentMessage
	mu          sync.Mutex
	stop        sync.Once
	suscriptors []*fakeMiddleware
}

func createFakeMiddleware() *fakeMiddleware {
	return &fakeMiddleware{
		deliveries:  make(chan middleware.Message, 100),
		sent:        make([]sentMessage, 0),
		suscriptors: make([]*fakeMiddleware, 0),
	}
}

func (f *fakeMiddleware) getSent() []sentMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sentMessage(nil), f.sent...)
}

func (f *fakeMiddleware) addSubscriber(sub *fakeMiddleware) {
	f.suscriptors = append(f.suscriptors, sub)
}

func (f *fakeMiddleware) Deliver(msg middleware.Message) {
	f.deliveries <- msg
}

func (f *fakeMiddleware) SendWithKey(m middleware.Message, key string) error {
	sent := sentMessage{msg: m, key: key}
	f.mu.Lock()
	f.sent = append(f.sent, sent)
	f.mu.Unlock()
	for _, sub := range f.suscriptors {
		sub.Deliver(m)
	}
	return nil
}

func (f *fakeMiddleware) StartConsuming(callback func(middleware.Message, func(), func())) error {
	for m := range f.deliveries {
		callback(m, func() {}, func() {})
	}
	return nil
}

func (f *fakeMiddleware) StopConsuming() error {
	f.stop.Do(func() {
		close(f.deliveries)
	})
	return nil
}

func (f *fakeMiddleware) Close() error {
	return nil
}

type sentMessage struct {
	msg middleware.Message
	key string
}

func (f *fakeMiddleware) Send(msg middleware.Message) error {
	return nil
}

func countWordsBatch(t *testing.T, clientId string, wordCounts ...uint32) middleware.Message {
	t.Helper()
	items := make([]inner.CountWordsPair, len(wordCounts))
	for i, count := range wordCounts {
		items[i] = inner.CountWordsPair{URL: fmt.Sprintf("url_%d", i), WordCount: count}
	}
	msg, err := inner.SerializeCountWordsBatch(clientId, "2020", items, false, 0)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func countWordsEOF(t *testing.T, clientId string, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeCountWordsBatch(clientId, "2020", nil, true, expected)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func createSum(t *testing.T, id int, joinAmount int, countWordsAmount int, join *fakeMiddleware) (*Sum, *fakeMiddleware, *fakeMiddleware) {
	t.Helper()
	input := createFakeMiddleware()
	control := createFakeMiddleware()
	sum := NewSum(SumConfig{
		Id:               id,
		SumPrefix:        "sum",
		JoinAmount:       joinAmount,
		JoinPrefix:       "agg",
		CountWordsAmount: countWordsAmount,
	}, input, control, join)
	return sum, input, control
}

func waitForSent(t *testing.T, f *fakeMiddleware, expected int) []sentMessage {
	t.Helper()
	timeout := time.Now().Add(2 * time.Second)
	m := f.getSent()
	for len(m) < expected {
		if time.Now().After(timeout) {
			t.Fatal("timeout waiting for sent messages")
		}
		time.Sleep(10 * time.Millisecond)
		m = f.getSent()
	}
	return m
}

func Test2SumsReceiveBatchesAndSendToJoin(t *testing.T) {
	join := createFakeMiddleware()

	sum, input, control := createSum(t, 1, 1, 1, join)

	sum2, input2, control2 := createSum(t, 2, 1, 1, join)
	control.addSubscriber(control2)
	control.addSubscriber(control)
	control2.addSubscriber(control)
	control2.addSubscriber(control2)

	var wg sync.WaitGroup
	for _, s := range []*Sum{sum, sum2} {
		wg.Add(1)
		go func(s *Sum) {
			defer wg.Done()
			if err := s.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(s)
	}

	t.Cleanup(func() {
		input.StopConsuming()
		input2.StopConsuming()
		wg.Wait()
	})

	input.Deliver(countWordsBatch(t, "c1", 3, 5, 2))
	input2.Deliver(countWordsBatch(t, "c1", 3, 4))

	input.Deliver(countWordsEOF(t, "c1", 2))
	waitForSent(t, control, 1)
	waitForSent(t, control2, 1)

	waitForSent(t, join, 2)

	expected := []struct {
		clientId string
		sum      int
		n        int
	}{
		{"c1", 17, 5},
	}

	join_sent := join.getSent()
	sumTotal := 0
	nTotal := 0
	clientId := ""
	for i := range join_sent {
		sent := join_sent[i]

		Id, _, sum, n, err := inner.DeserializeSumQ5Partial(&sent.msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		sumTotal += int(sum)
		nTotal += int(n)
		clientId = Id
	}

	if sumTotal != expected[0].sum || nTotal != expected[0].n || clientId != expected[0].clientId {
		t.Fatalf("Expected sum %d and n %d, got sum %d and n %d", expected[0].sum, expected[0].n, sumTotal, nTotal)
	}
}

type clientTotal struct {
	sum      int64
	n        int64
	replicas map[int]bool
}

func Test3SumsInterleaveClientEOFsAcross2Joins(t *testing.T) {
	join := createFakeMiddleware()

	var sums []*Sum
	var inputs, controls []*fakeMiddleware
	for id := 1; id <= 3; id++ {
		sum, input, control := createSum(t, id, 2, 2, join)
		sums = append(sums, sum)
		inputs = append(inputs, input)
		controls = append(controls, control)
	}
	for _, control := range controls {
		for _, other := range controls {
			control.addSubscriber(other)
		}
	}

	var wg sync.WaitGroup
	for _, s := range sums {
		wg.Add(1)
		go func(s *Sum) {
			defer wg.Done()
			if err := s.Run(); err != nil {
				t.Errorf("run: %v", err)
			}
		}(s)
	}

	t.Cleanup(func() {
		for _, input := range inputs {
			input.StopConsuming()
		}
		wg.Wait()
	})

	// c1: A sends 2 batches and B sends 1 -> sum 13, n 4
	// c2: A sends 1 batch and B sends 2 -> sum 21, n 6
	inputs[0].Deliver(countWordsBatch(t, "c1", 3, 5))
	inputs[1].Deliver(countWordsEOF(t, "c1", 2))
	inputs[2].Deliver(countWordsBatch(t, "c2", 6, 1, 3))
	inputs[0].Deliver(countWordsEOF(t, "c2", 1))
	inputs[1].Deliver(countWordsBatch(t, "c2", 2, 2))
	inputs[2].Deliver(countWordsEOF(t, "c1", 1))
	inputs[0].Deliver(countWordsBatch(t, "c2", 7))
	inputs[1].Deliver(countWordsBatch(t, "c1", 4))
	inputs[2].Deliver(countWordsBatch(t, "c1", 1))
	inputs[1].Deliver(countWordsEOF(t, "c2", 2))

	sent := waitForSent(t, join, 6)
	if len(sent) != 6 {
		t.Fatalf("expected 6 partials sent to joins, got %d", len(sent))
	}

	// routing by hash: c1 goes to agg_2 and c2 to agg_1
	expectedKeys := map[string]string{"c1": "agg_2", "c2": "agg_1"}
	totals := map[string]*clientTotal{}
	for i, s := range sent {
		clientId, replicaId, sum, n, err := inner.DeserializeSumQ5Partial(&s.msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if s.key != expectedKeys[clientId] {
			t.Errorf("%s: expected key %s, got %s", clientId, expectedKeys[clientId], s.key)
		}

		total, ok := totals[clientId]
		if !ok {
			total = &clientTotal{replicas: map[int]bool{}}
			totals[clientId] = total
		}
		total.sum += sum
		total.n += n
		total.replicas[replicaId] = true
	}

	expected := map[string]clientTotal{
		"c1": {sum: 13, n: 4},
		"c2": {sum: 21, n: 6},
	}
	for clientId, want := range expected {
		got, ok := totals[clientId]
		if !ok {
			t.Fatalf("%s: no partials sent", clientId)
		}
		if len(got.replicas) != 3 {
			t.Errorf("%s: expected one partial from each of the 3 sums, got %v", clientId, got.replicas)
		}
		if got.sum != want.sum || got.n != want.n {
			t.Errorf("%s: expected sum %d and n %d, got sum %d and n %d", clientId, want.sum, want.n, got.sum, got.n)
		}
	}
}
