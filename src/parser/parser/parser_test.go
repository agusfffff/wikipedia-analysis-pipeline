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

// startParser runs the parser against input in a goroutine and stops it when the test ends.
func startParser(t *testing.T, input middleware.Middleware, publisher middleware.Middleware) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		_ = NewParser(publisher).Run(input)
		close(done)
	}()
	t.Cleanup(func() {
		_ = input.StopConsuming()
		<-done
	})
}

func TestForwardsEOFToEofKey(t *testing.T) {
	input := middlewaretest.New()
	publisher := middlewaretest.New()
	startParser(t, input, publisher)

	eof, err := inner.SerializeArticlesBatch("c1", nil, true)
	if err != nil {
		t.Fatalf("serializing EOF batch: %v", err)
	}
	input.Deliver(*eof)

	sent := middlewaretest.WaitForSent(t, publisher, 1)
	if sent[0].Key != "eof" {
		t.Errorf("EOF published with key %q, want %q", sent[0].Key, "eof")
	}

	clientID, articles, isEOF, err := inner.DeserializeParsedArticlesBatch(&sent[0].Msg)
	if err != nil {
		t.Fatalf("deserializing forwarded EOF: %v", err)
	}
	if clientID != "c1" || !isEOF || len(articles) != 0 {
		t.Errorf("forwarded EOF = (client %q, isEOF %v, %d articles), want (c1, true, 0)", clientID, isEOF, len(articles))
	}
}

func TestPublishesOneBatchPerRoutingKey(t *testing.T) {
	input := middlewaretest.New()
	publisher := middlewaretest.New()
	startParser(t, input, publisher)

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
