package parser

import (
	"path/filepath"
	"testing"
	"time"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/middleware/middlewaretest"
	"tp-wikimedia/common/model"
)

func TestClassesOf(t *testing.T) {
	cases := []struct {
		name     string
		article  model.Article
		expected []articleClass
	}{
		{
			name:     "pre2021 en with bio and abstract hits all three",
			article:  model.Article{DateModified: "2020-12-31", Language: "en", Sections: `[{"name":"Biography"}]`, Abstract: "abs"},
			expected: []articleClass{classQ1, classBio, classAbstract},
		},
		{
			name:     "2021 en bio with abstract is abstract only",
			article:  model.Article{DateModified: "2021-01-01", Language: "en", Sections: `[{"name":"Biography"}]`, Abstract: "abs"},
			expected: []articleClass{classAbstract},
		},
		{
			name:     "pre2021 fr bio without abstract is bio only",
			article:  model.Article{DateModified: "2020-01-01", Language: "fr", Sections: `[{"name":"Biographie"}]`, Abstract: ""},
			expected: []articleClass{classBio},
		},
		{
			name:     "pre2021 en without bio or abstract is q1 only",
			article:  model.Article{DateModified: "2020-01-01", Language: "en", Sections: `[]`, Abstract: " "},
			expected: []articleClass{classQ1},
		},
		{
			name:     "invalid sections json means no bio",
			article:  model.Article{DateModified: "2020-01-01", Language: "en", Sections: "not json", Abstract: "abs"},
			expected: []articleClass{classQ1, classAbstract},
		},
		{
			name:     "other language with abstract is not classified",
			article:  model.Article{DateModified: "2020-01-01", Language: "de", Sections: `[]`, Abstract: "abs"},
			expected: nil,
		},
		{
			name:     "rfc3339 date format",
			article:  model.Article{DateModified: "2020-06-01T10:00:00Z", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: []articleClass{classQ1, classAbstract},
		},
		{
			name:     "epoch millis in 2020 is pre2021",
			article:  model.Article{DateModified: "1577836800000", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: []articleClass{classQ1, classAbstract},
		},
		{
			name:     "epoch millis in 2021 is not pre2021",
			article:  model.Article{DateModified: "1609459200000", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: []articleClass{classAbstract},
		},
		{
			name:     "unparseable date means not pre2021",
			article:  model.Article{DateModified: "fecha-rara", Language: "en", Sections: `[]`, Abstract: "abs"},
			expected: []articleClass{classAbstract},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classesOf(tc.article)
			if len(got) != len(tc.expected) {
				t.Fatalf("classesOf(%+v) = %v, want %v", tc.article, got, tc.expected)
			}
			for i, class := range tc.expected {
				if got[i] != class {
					t.Errorf("classesOf(%+v)[%d] = %v, want %v", tc.article, i, got[i], class)
				}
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
func startParser(t *testing.T, input middleware.Middleware, q1, q2, q3, control *middlewaretest.FakeMiddleware) {
	t.Helper()
	control.Subscribe(control)
	done := make(chan struct{})
	go func() {
		_ = NewParser([ClassCount]middleware.Middleware{q1, q2, q3}, control, 1).Run(input)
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

func TestPublishesOneBatchPerClass(t *testing.T) {
	input := middlewaretest.New()
	q1 := middlewaretest.New()
	q2 := middlewaretest.New()
	q3 := middlewaretest.New()
	control := middlewaretest.New()
	startParser(t, input, q1, q2, q3, control)

	articles := []model.Article{
		article("2020-01-01", "en", `[{"name":"Biography"}]`, "abs"), // q1 + bio + abstract
		article("2021-06-15", "en", `[{"name":"Biography"}]`, "abs"), // abstract
		article("2020-02-02", "en", `[]`, "abs"),                     // q1 + abstract
		article("2021-06-15", "fr", `[]`, ""),                        // none
	}
	batch, err := inner.SerializeArticlesBatch("c1", articles, false)
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	input.Deliver(*batch)

	wantGroups := map[articleClass][]model.Article{
		classQ1:       {project(classQ1, articles[0]), project(classQ1, articles[2])},
		classBio:      {project(classBio, articles[0])},
		classAbstract: {project(classAbstract, articles[0]), project(classAbstract, articles[1]), project(classAbstract, articles[2])},
	}
	fakes := map[articleClass]*middlewaretest.FakeMiddleware{
		classQ1:       q1,
		classBio:      q2,
		classAbstract: q3,
	}

	for class, fake := range fakes {
		sent := middlewaretest.WaitForSent(t, fake, 1)
		clientID, got, isEOF, err := inner.DeserializeParsedArticlesBatch(&sent[0].Msg)
		if err != nil {
			t.Fatalf("deserializing %s batch: %v", class, err)
		}
		if clientID != "c1" || isEOF {
			t.Errorf("%s batch: clientID = %q, isEOF = %v, want c1, false", class, clientID, isEOF)
		}
		want := wantGroups[class]
		if len(got) != len(want) {
			t.Fatalf("%s batch: %d articles, want %d", class, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("%s batch article[%d] = %+v, want %+v", class, i, got[i], want[i])
			}
		}
	}

	// each queue carries only its class fields: everything else is zeroed
	for _, a := range mustArticles(t, q1) {
		if a.Name != "" || a.Language != "" || a.Sections != "" || a.ImageURL != "" || a.Abstract != "" {
			t.Errorf("Q1 batch carries unused fields: %+v", a)
		}
	}
	for _, a := range mustArticles(t, q2) {
		if a.DateModified != "" || a.Language != "" || a.Sections != "" || a.Abstract != "" {
			t.Errorf("Q2 batch carries unused fields: %+v", a)
		}
	}
	for _, a := range mustArticles(t, q3) {
		if a.Name != "" || a.Sections != "" || a.ImageURL != "" {
			t.Errorf("Q3 batch carries unused fields: %+v", a)
		}
	}
}

func mustArticles(t *testing.T, fake *middlewaretest.FakeMiddleware) []model.Article {
	t.Helper()
	sent := middlewaretest.WaitForSent(t, fake, 1)
	_, got, _, err := inner.DeserializeParsedArticlesBatch(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserializing batch: %v", err)
	}
	return got
}

func TestPublishesClosurePerQueue(t *testing.T) {
	input := middlewaretest.New()
	q1 := middlewaretest.New()
	q2 := middlewaretest.New()
	q3 := middlewaretest.New()
	control := middlewaretest.New()
	startParser(t, input, q1, q2, q3, control)

	articles := []model.Article{
		article("2020-01-01", "en", `[{"name":"Biography"}]`, "abs"), // q1 + bio + abstract
		article("2021-06-15", "en", `[]`, "abs"),                     // abstract
	}
	batch, err := inner.SerializeArticlesBatch("c1", articles, false)
	if err != nil {
		t.Fatalf("serializing batch: %v", err)
	}
	input.Deliver(*batch)
	input.Deliver(articlesEOF(t, "c1", "gateway_1", 1))

	q1Sent := middlewaretest.WaitForSent(t, q1, 2) // 1 data batch + ParsedEOF
	clientID, replicaID, q1c, bioc, abstractc, err := inner.DeserializeParsedEOF(&q1Sent[1].Msg)
	if err != nil {
		t.Fatalf("deserializing Q1 ParsedEOF: %v", err)
	}
	if clientID != "c1" || replicaID != 1 {
		t.Errorf("Q1 ParsedEOF header = (%q, replica %d), want (c1, 1)", clientID, replicaID)
	}
	if q1c != 1 || bioc != 1 || abstractc != 1 {
		t.Errorf("Q1 ParsedEOF counts = (q1 %d, bio %d, abstract %d), want (1, 1, 1)", q1c, bioc, abstractc)
	}

	q2Sent := middlewaretest.WaitForSent(t, q2, 2) // 1 data batch + ParsedEOF
	if _, _, q1c, bioc, abstractc, err := inner.DeserializeParsedEOF(&q2Sent[1].Msg); err != nil {
		t.Fatalf("deserializing Q2 ParsedEOF: %v", err)
	} else if q1c != 1 || bioc != 1 || abstractc != 1 {
		t.Errorf("Q2 ParsedEOF counts = (q1 %d, bio %d, abstract %d), want (1, 1, 1)", q1c, bioc, abstractc)
	}

	q3Sent := middlewaretest.WaitForSent(t, q3, 2) // 1 data batch + ParsedEOF
	if _, _, q1c, bioc, abstractc, err := inner.DeserializeParsedEOF(&q3Sent[1].Msg); err != nil {
		t.Fatalf("deserializing Q3 ParsedEOF: %v", err)
	} else if q1c != 1 || bioc != 1 || abstractc != 1 {
		t.Errorf("Q3 ParsedEOF counts = (q1 %d, bio %d, abstract %d), want (1, 1, 1)", q1c, bioc, abstractc)
	}
}

func TestEachParserReplicaPublishesItsClosure(t *testing.T) {
	// every replica closes the client and publishes its own closure with its
	// partial counts, like sum_q5 sends one partial per replica to the joiner
	input1 := middlewaretest.New()
	input2 := middlewaretest.New()
	control1 := middlewaretest.New()
	control2 := middlewaretest.New()
	for _, c := range []*middlewaretest.FakeMiddleware{control1, control2} {
		c.Subscribe(control1)
		c.Subscribe(control2)
	}

	q1_1, q2_1, q3_1 := middlewaretest.New(), middlewaretest.New(), middlewaretest.New()
	q1_2, q2_2, q3_2 := middlewaretest.New(), middlewaretest.New(), middlewaretest.New()

	done := make(chan struct{}, 2)
	go func() {
		_ = NewParser([ClassCount]middleware.Middleware{q1_1, q2_1, q3_1}, control1, 1).Run(input1)
		done <- struct{}{}
	}()
	go func() {
		_ = NewParser([ClassCount]middleware.Middleware{q1_2, q2_2, q3_2}, control2, 2).Run(input2)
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

	type closure struct{ q1, bio, abstract uint32 }
	eofs := map[int]closure{}

	// replica 1 consumed the batch (data + ParsedEOF); replica 2 only got the
	// closure report through the control exchange (ParsedEOF only)
	sent1 := middlewaretest.WaitForSent(t, q1_1, 2)
	_, replicaID, q1c, bioc, abstractc, err := inner.DeserializeParsedEOF(&sent1[1].Msg)
	if err != nil {
		t.Fatalf("deserializing replica 1 ParsedEOF: %v", err)
	}
	eofs[replicaID] = closure{q1c, bioc, abstractc}

	sent2 := middlewaretest.WaitForSent(t, q1_2, 1)
	_, replicaID, q1c, bioc, abstractc, err = inner.DeserializeParsedEOF(&sent2[0].Msg)
	if err != nil {
		t.Fatalf("deserializing replica 2 ParsedEOF: %v", err)
	}
	eofs[replicaID] = closure{q1c, bioc, abstractc}

	if eofs[1] != (closure{1, 1, 1}) {
		t.Errorf("replica 1 counts = %+v, want {1 1 1}", eofs[1])
	}
	if eofs[2] != (closure{0, 0, 0}) {
		t.Errorf("replica 2 counts = %+v, want zero counts", eofs[2])
	}
}

func TestParserAbortDropsDiskStateAndIgnoresLateBatches(t *testing.T) {
	stateDir := t.TempDir()
	t.Setenv("STATE_DIR", stateDir)

	input := middlewaretest.New()
	control := middlewaretest.New()
	control.Subscribe(control)
	q1, q2, q3 := middlewaretest.New(), middlewaretest.New(), middlewaretest.New()

	done := make(chan struct{})
	go func() {
		_ = NewParserWithQuantities([ClassCount]middleware.Middleware{q1, q2, q3}, control, 1, 1, 2).Run(input)
		close(done)
	}()
	t.Cleanup(func() {
		_ = input.StopConsuming()
		<-done
	})

	batch, _ := inner.SerializeArticlesBatch("c_abort", []model.Article{
		article("2020-01-01", "en", `[{"name":"Biography"}]`, "abs"),
	}, false, 1)
	input.Deliver(*batch)
	middlewaretest.WaitForSent(t, q1, 1)

	// Verify per-client state files exist before abort
	before, _ := filepath.Glob(filepath.Join(stateDir, "parser_1", "*", "state_*.bin"))
	if len(before) == 0 {
		t.Fatal("expected per-client state files before abort")
	}

	abortMsg, _ := inner.SerializeClientAbort("c_abort")
	input.Deliver(*abortMsg)
	// Q1 receives 1 data batch + 2 MsgClientAbort (one per results_q1 replica)
	sentQ1 := middlewaretest.WaitForSent(t, q1, 3)
	if sentQ1[1].Key != "1" || sentQ1[2].Key != "2" {
		t.Fatalf("expected abort routed to Q1 replicas 1 and 2, got %q and %q", sentQ1[1].Key, sentQ1[2].Key)
	}
	middlewaretest.WaitForSent(t, q2, 2)
	middlewaretest.WaitForSent(t, q3, 2)

	// Per-client files must be deleted
	after, _ := filepath.Glob(filepath.Join(stateDir, "parser_1", "*", "state_*.bin"))
	if len(after) != 0 {
		t.Fatalf("expected 0 per-client state files after abort, got %v", after)
	}

	// Idempotent second abort + late batch must not re-create files or emit more messages
	input.Deliver(*abortMsg)
	input.Deliver(*batch)
	time.Sleep(50 * time.Millisecond)

	if len(q1.GetSent()) != 3 {
		t.Fatalf("expected no extra Q1 messages after abort, got %d", len(q1.GetSent()))
	}
	afterLate, _ := filepath.Glob(filepath.Join(stateDir, "parser_1", "*", "state_*.bin"))
	if len(afterLate) != 0 {
		t.Fatalf("expected 0 per-client state files after late batch, got %v", afterLate)
	}
}
