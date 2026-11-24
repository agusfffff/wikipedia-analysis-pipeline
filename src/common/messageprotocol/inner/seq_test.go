package inner

import (
	"testing"

	"tp-wikimedia/common/model"
)

func TestBatchSequenceRoundTrips(t *testing.T) {
	art := model.Article{URL: "https://en.wikipedia.org/wiki/Go", Name: "Go"}

	// 1. ArticlesBatch
	m1, err := SerializeArticlesBatch("c1", []model.Article{art}, false, 42)
	if err != nil {
		t.Fatalf("SerializeArticlesBatch failed: %v", err)
	}
	cid, arts, _, _, _, seq, err := DeserializeArticlesBatchWithSeq(m1)
	if err != nil || cid != "c1" || len(arts) != 1 || seq != 42 {
		t.Fatalf("ArticlesBatch got (%q, %d arts, seq=%d, err=%v)", cid, len(arts), seq, err)
	}

	// 2. ParsedArticlesBatch
	m2, err := SerializeParsedArticlesBatchWithSeq("c1", 2, 77, []model.Article{art}, false)
	if err != nil {
		t.Fatalf("SerializeParsedArticlesBatchWithSeq failed: %v", err)
	}
	cid, orig, seq, arts, _, err := DeserializeParsedArticlesBatchWithSeq(m2)
	if err != nil || cid != "c1" || orig != 2 || seq != 77 || len(arts) != 1 {
		t.Fatalf("ParsedArticlesBatch got (%q, orig=%d, seq=%d, err=%v)", cid, orig, seq, err)
	}

	// 3. WordsBatch
	m3, err := SerializeWordsBatchWithSeq("c1", 3, 99, []TokenizedArticle{{URL: art.URL}}, false, 0)
	if err != nil {
		t.Fatalf("SerializeWordsBatchWithSeq failed: %v", err)
	}
	cid, orig, seq, items, _, _, err := DeserializeWordsBatchWithSeq(m3)
	if err != nil || cid != "c1" || orig != 3 || seq != 99 || len(items) != 1 {
		t.Fatalf("WordsBatch got (%q, orig=%d, seq=%d, err=%v)", cid, orig, seq, err)
	}

	// 4. SplitWordsBatch
	m4, err := SerializeSplitWordsBatchWithSeq("c1", 1, 12, []WordLanguagesPair{{Word: "go", Languages: []string{"en"}}}, false, 0)
	if err != nil {
		t.Fatalf("SerializeSplitWordsBatchWithSeq failed: %v", err)
	}
	cid, orig, seq, pairs, _, _, err := DeserializeSplitWordsBatchWithSeq(m4)
	if err != nil || cid != "c1" || orig != 1 || seq != 12 || len(pairs) != 1 {
		t.Fatalf("SplitWordsBatch got (%q, orig=%d, seq=%d, err=%v)", cid, orig, seq, err)
	}

	// 5. SumQ4Batch
	m5, err := SerializeSumQ4BatchWithSeq("c1", 2, 55, []WordCountPair{{Word: "go", Count: 5}}, false, 0)
	if err != nil {
		t.Fatalf("SerializeSumQ4BatchWithSeq failed: %v", err)
	}
	cid, orig, seq, counts, _, _, err := DeserializeSumQ4BatchWithSeq(m5)
	if err != nil || cid != "c1" || orig != 2 || seq != 55 || len(counts) != 1 {
		t.Fatalf("SumQ4Batch got (%q, orig=%d, seq=%d, err=%v)", cid, orig, seq, err)
	}

	// 6. CountWordsBatch
	m6, err := SerializeCountWordsBatchWithSeq("c1", 1, 33, "2021", []CountWordsPair{{URL: art.URL, WordCount: 10}}, false, 0)
	if err != nil {
		t.Fatalf("SerializeCountWordsBatchWithSeq failed: %v", err)
	}
	cid, orig, seq, period, cwItems, _, _, err := DeserializeCountWordsBatchWithSeq(m6)
	if err != nil || cid != "c1" || orig != 1 || seq != 33 || period != "2021" || len(cwItems) != 1 {
		t.Fatalf("CountWordsBatch got (%q, orig=%d, seq=%d, err=%v)", cid, orig, seq, err)
	}

	// 7. CountWordsSum
	m7, err := SerializeCountWordsSumWithSeq("c1", 2, 44, 100, 5, false, 0)
	if err != nil {
		t.Fatalf("SerializeCountWordsSumWithSeq failed: %v", err)
	}
	cid, orig, seq, sum, cnt, _, _, err := DeserializeCountWordsSumWithSeq(m7)
	if err != nil || cid != "c1" || orig != 2 || seq != 44 || sum != 100 || cnt != 5 {
		t.Fatalf("CountWordsSum got (%q, orig=%d, seq=%d, err=%v)", cid, orig, seq, err)
	}

	// 8. QueryResult
	m8, err := SerializeQueryResultWithSeq("c1", model.Query1, 3, 8, false, "payload")
	if err != nil {
		t.Fatalf("SerializeQueryResultWithSeq failed: %v", err)
	}
	cid, qid, orig, seq, isEnd, payload, err := DeserializeQueryResultWithSeq(m8)
	if err != nil || cid != "c1" || qid != model.Query1 || orig != 3 || seq != 8 || isEnd || payload != "payload" {
		t.Fatalf("QueryResult got (%q, qid=%d, orig=%d, seq=%d, err=%v)", cid, qid, orig, seq, err)
	}
}
