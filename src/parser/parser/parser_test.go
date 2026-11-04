package parser

import (
	"testing"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func TestRoutingKey(t *testing.T) {
	cases := []struct {
		name     string
		article  model.Article
		expected string
	}{
		{
			name:     "pre2021 en with bio and abstract",
			article:  model.Article{DateModified: "2020-12-31", Language: "en", Sections: `[{"name":"Biography"}]`, Abstract: "abs"},
			expected: "true.en.true.true",
		},
		{
			name:     "2021 is not pre2021",
			article:  model.Article{DateModified: "2021-01-01", Language: "en", Sections: `[{"name":"Biography"}]`, Abstract: "abs"},
			expected: "false.en.true.true",
		},
		{
			name:     "french bio without abstract",
			article:  model.Article{DateModified: "2020-01-01", Language: "fr", Sections: `[{"name":"Biographie"}]`, Abstract: ""},
			expected: "true.fr.false.true",
		},
		{
			name:     "lowercase bio section and whitespace-only abstract",
			article:  model.Article{DateModified: "2020-01-01", Language: "en", Sections: `[{"name":"Early life"},{"name":"biography"}]`, Abstract: " "},
			expected: "true.en.false.true",
		},
		{
			name:     "invalid sections json means no bio",
			article:  model.Article{DateModified: "2020-01-01", Language: "en", Sections: "not json", Abstract: "abs"},
			expected: "true.en.true.false",
		},
		{
			name:     "other language passes through",
			article:  model.Article{DateModified: "2020-01-01", Language: "de", Sections: `[]`, Abstract: "abs"},
			expected: "true.de.true.false",
		},
		{
			name:     "rfc3339 date format",
			article:  model.Article{DateModified: "2020-06-01T10:00:00Z", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: "true.en.true.false",
		},
		{
			name:     "epoch millis after 2020 is not pre2021",
			article:  model.Article{DateModified: "1730379520000", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: "false.en.true.false",
		},
		{
			name:     "epoch millis in 2020 is pre2021",
			article:  model.Article{DateModified: "1577836800000", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: "true.en.true.false",
		},
		{
			name:     "epoch millis in 2021 is not pre2021",
			article:  model.Article{DateModified: "1609459200000", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: "false.en.true.false",
		},
		{
			name:     "unparseable date means not pre2021",
			article:  model.Article{DateModified: "fecha-rara", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: "false.en.true.false",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := RoutingKey(tc.article); got != tc.expected {
				t.Errorf("RoutingKey(%+v) = %q, want %q", tc.article, got, tc.expected)
			}
		})
	}
}

func article(date, lang, sections, abstract string) model.Article {
	return model.Article{
		URL:          "https://" + lang + ".wikipedia.org/wiki/Article" + date,
		Name:         "Article " + date,
		DateModified: date,
		Language:     lang,
		Sections:     sections,
		ImageURL:     "https://img/" + lang + date + ".jpg",
		Abstract:     abstract,
	}
}

// startParser runs a single-replica parser against input in a goroutine and
// stops it when the test ends. The control exchange is subscribed to itself
// so published reports are echoed back, like a real fanout.
func startParser(t *testing.T, input middleware.Middleware, publisher middleware.Middleware, control *middlewaretest.FakeMiddleware) {
	t.Helper()
	control.Subscribe(control)
	done := make(chan struct{})
	go func() {
		_ = NewParser(publisher, control, 1).Run(input)
		close(done)
	}()
	t.Cleanup(func() {
		_ = input.StopConsuming()
		<-done
	})
}

func articlesEOF(t *testing.T, clientID, sourceID string, expected uint32) middleware.Message {
	t.Helper()
	msg, err := inner.SerializeArticlesEOF(clientID, sourceID, expected)
	if err != nil {
		t.Fatalf("serializing EOF: %v", err)
	}
	return *msg
}

func TestPublishesParsedEOFWithClassCounts(t *testing.T) {
	input := middlewaretest.New()
	publisher := middlewaretest.New()
	control := middlewaretest.New()
	startParser(t, input, publisher, control)

	// batch 1: one q1 article (true.en.true.true belongs to q1, bio, abstract)
	articles1 := []model.Article{
		article("2020-01-01", "en", `[{"name":"Biography"}]`, "abs"),
	}
	batch1, err := inner.SerializeArticlesBatch("c1", articles1, false)
	if err != nil {
		t.Fatalf("serializing batch 1: %v", err)
	}
	input.Deliver(*batch1)

	// batch 2: one q1 + abstract article, one abstract-only (false.en.true.false)
	articles2 := []model.Article{
		article("2020-02-02", "en", `[]`, "abs"),
		article("2021-06-15", "en", `[]`, "abs"),
	}
	batch2, err := inner.SerializeArticlesBatch("c1", articles2, false)
	if err != nil {
		t.Fatalf("serializing batch 2: %v", err)
	}
	input.Deliver(*batch2)

	input.Deliver(articlesEOF(t, "c1", "gateway_1", 2))

	sent := middlewaretest.WaitForSent(t, publisher, 4) // 3 data groups + 1 ParsedEOF
	last := sent[3]
	if last.Key != "eof" {
		t.Errorf("ParsedEOF published with key %q, want eof", last.Key)
	}
	clientID, replicaID, q1, bio, abstract, err := inner.DeserializeParsedEOF(&last.Msg)
	if err != nil {
		t.Fatalf("deserializing ParsedEOF: %v", err)
	}
	if clientID != "c1" || replicaID != 1 {
		t.Errorf("ParsedEOF header = (%q, replica %d), want (c1, 1)", clientID, replicaID)
	}
	// class counters count published group batches: q1 groups: true.en.true.true
	// (batch 1) and true.en.true.false (batch 2) -> 2; bio groups: only batch 1
	// -> 1; abstract groups: batch 1 plus the two of batch 2 -> 3
	if q1 != 2 || bio != 1 || abstract != 3 {
		t.Errorf("ParsedEOF counts = (q1 %d, bio %d, abstract %d), want (2, 1, 3)", q1, bio, abstract)
	}
}

func TestEachParserReplicaPublishesItsParsedEOF(t *testing.T) {
	// every replica closes the client and publishes its own ParsedEOF with its
	// partial counts, like sum_q5 sends one partial per replica to the joiner
	input1 := middlewaretest.New()
	input2 := middlewaretest.New()
	publisher := middlewaretest.New()
	control1 := middlewaretest.New()
	control2 := middlewaretest.New()
	for _, c := range []*middlewaretest.FakeMiddleware{control1, control2} {
		c.Subscribe(control1)
		c.Subscribe(control2)
	}

	done := make(chan struct{}, 2)
	go func() {
		_ = NewParser(publisher, control1, 1).Run(input1)
		done <- struct{}{}
	}()
	go func() {
		_ = NewParser(publisher, control2, 2).Run(input2)
		done <- struct{}{}
	}()
	t.Cleanup(func() {
		_ = input1.StopConsuming()
		_ = input2.StopConsuming()
		<-done
		<-done
	})

	articles := []model.Article{
		article("2020-01-01", "en", `[{"name":"Biography"}]`, "abs"),
	}
	batch, err := inner.SerializeArticlesBatch("c1", articles, false)
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	input1.Deliver(*batch)
	input1.Deliver(articlesEOF(t, "c1", "gateway_1", 1))

	sent := middlewaretest.WaitForSent(t, publisher, 3) // 1 data group + 1 ParsedEOF per replica

	type eof struct{ q1, bio, abstract uint32 }
	eofs := map[int]eof{}
	for _, s := range sent[1:] {
		if s.Key != "eof" {
			t.Fatalf("message published with key %q, want eof", s.Key)
		}
		_, replicaID, q1, bio, abstract, err := inner.DeserializeParsedEOF(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing ParsedEOF: %v", err)
		}
		eofs[replicaID] = eof{q1, bio, abstract}
	}

	if eofs[1] != (eof{1, 1, 1}) {
		t.Errorf("replica 1 counts = %+v, want {1 1 1}", eofs[1])
	}
	if eofs[2] != (eof{0, 0, 0}) {
		t.Errorf("replica 2 counts = %+v, want zero counts", eofs[2])
	}
}

func TestPublishesOneBatchPerRoutingKey(t *testing.T) {
	input := middlewaretest.New()
	publisher := middlewaretest.New()
	control := middlewaretest.New()
	startParser(t, input, publisher, control)

	articles := []model.Article{
		article("2020-01-01", "en", `[{"name":"Biography"}]`, "abs"), // true.en.true.true
		article("2021-06-15", "en", `[{"name":"Biography"}]`, "abs"), // false.en.true.true
		article("2020-02-02", "en", `[{"name":"Biography"}]`, "abs"), // true.en.true.true
		article("2021-06-15", "fr", `[]`, ""),                        // false.fr.false.false
	}
	batch, err := inner.SerializeArticlesBatch("c1", articles, false)
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	input.Deliver(*batch)

	sent := middlewaretest.WaitForSent(t, publisher, 3)

	byKey := make(map[string]middlewaretest.Sent)
	for _, s := range sent {
		if _, dup := byKey[s.Key]; dup {
			t.Errorf("two messages published with key %q", s.Key)
		}
		byKey[s.Key] = s
	}

	wantGroups := map[string][]model.Article{
		"true.en.true.true":    {articles[0], articles[2]},
		"false.en.true.true":   {articles[1]},
		"false.fr.false.false": {articles[3]},
	}
	if len(byKey) != len(wantGroups) {
		t.Fatalf("published %d keys, want %d", len(byKey), len(wantGroups))
	}

	for key, wantArticles := range wantGroups {
		s, ok := byKey[key]
		if !ok {
			t.Errorf("no message published with key %q", key)
			continue
		}
		clientID, got, isEOF, err := inner.DeserializeParsedArticlesBatch(&s.Msg)
		if err != nil {
			t.Fatalf("deserializing message for key %q: %v", key, err)
		}
		if clientID != "c1" || isEOF {
			t.Errorf("key %q: clientID = %q, isEOF = %v, want c1, false", key, clientID, isEOF)
		}
		if len(got) != len(wantArticles) {
			t.Fatalf("key %q: %d articles, want %d", key, len(got), len(wantArticles))
		}
		for i, want := range wantArticles {
			if got[i] != want {
				t.Errorf("key %q article[%d] = %+v, want %+v", key, i, got[i], want)
			}
		}
	}
}
