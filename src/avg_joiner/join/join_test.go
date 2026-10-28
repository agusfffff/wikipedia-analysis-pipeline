package join

import (
	"testing"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
)

type fakeMiddleware struct {
	toDeliver []middleware.Message
	sent      []sentMessage
}

func (f *fakeMiddleware) SendWithKey(m middleware.Message, key string) error {
	f.sent = append(f.sent, sentMessage{m, key})
	return nil
}

func (f *fakeMiddleware) StartConsuming(callback func(middleware.Message, func(), func())) error {
	for m := range f.toDeliver {
		callback(f.toDeliver[m], func() {}, func() {})
	}
	return nil
}

func (f *fakeMiddleware) StopConsuming() error {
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

func q5Partial(t *testing.T, clientId string, sumReplica int, sum, n int64) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeSumQ5Partial(clientId, sumReplica, sum, n)
	if err != nil {
		t.Fatal(err)
	}
	return *msg
}

func TestJoinReceivesPartialSsFromNSums(t *testing.T) {
	input := &fakeMiddleware{toDeliver: []middleware.Message{
		q5Partial(t, "c1", 1, 10, 2),
		q5Partial(t, "c2", 1, 5, 1),
		q5Partial(t, "c1", 2, 20, 3),
		q5Partial(t, "c2", 2, 7, 2),
		q5Partial(t, "c1", 3, 6, 1),
		q5Partial(t, "c2", 3, 3, 1),
	}}

	filters := &fakeMiddleware{}
	join := NewJoin(JoinConfig{
		Id:               1,
		JoinPrefix:       "agg",
		PromedioExchange: "promedio",
		SumAmount:        3,
	}, input, filters)

	join.Run()

	if len(filters.sent) < 2 {
		t.Fatalf("Expected 2 message sent to filters, got %d", len(filters.sent))
	}
	expected := []struct {
		clientId string
		average  float64
	}{
		{"c1", 6},
		{"c2", 3.75},
	}

	for i, want := range expected {
		sent := filters.sent[i]

		if sent.key != "promedio" {
			t.Errorf("sent[%d]: expected key promedio, got %s", i, sent.key)
		}

		clientId, average, err := inner.DeserializeAverageBroadcast(&sent.msg)
		if err != nil {
			t.Fatalf("sent[%d]: %v", i, err)
		}
		if clientId != want.clientId || average != want.average {
			t.Errorf("sent[%d]: expected %s=%v, got %s=%v", i, want.clientId, want.average, clientId, average)
		}
	}

}

func TestJoinIgnoresDuplicatedPartialFromSameSum(t *testing.T) {
	input := &fakeMiddleware{toDeliver: []middleware.Message{
		q5Partial(t, "c1", 1, 10, 2),
		q5Partial(t, "c1", 1, 10, 2),
		q5Partial(t, "c1", 2, 20, 3),
	}}

	filters := &fakeMiddleware{}
	join := NewJoin(JoinConfig{
		Id:               1,
		JoinPrefix:       "agg",
		PromedioExchange: "promedio",
		SumAmount:        2,
	}, input, filters)

	join.Run()

	if len(filters.sent) != 1 {
		t.Fatalf("Expected 1 message sent to filters, got %d", len(filters.sent))
	}

	clientId, average, err := inner.DeserializeAverageBroadcast(&filters.sent[0].msg)
	if err != nil {
		t.Fatal(err)
	}
	if clientId != "c1" || average != 6 {
		t.Errorf("expected c1=6, got %s=%v", clientId, average)
	}
}
