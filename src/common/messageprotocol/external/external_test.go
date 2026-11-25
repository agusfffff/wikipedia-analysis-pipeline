package external_test

import (
	"bytes"
	"testing"

	"tp-wikimedia/common/messageprotocol/external"
	"tp-wikimedia/common/model"
)

func sampleRawArticle(suffix string, id int64) model.RawArticle {
	return model.RawArticle{
		Abstract:           "Abstract summary " + suffix,
		AdditionalEntities: `{"entity": "Q12345"}` + suffix,
		DateCreated:        "2023-01-01T12:00:00Z",
		DateModified:       "2024-05-15T08:30:00Z",
		Description:        "Sample description " + suffix,
		Event:              `{"type": "edit"}` + suffix,
		Identifier:         id,
		Image: model.RawImage{
			ContentURL: "https://upload.wikimedia.org/wikipedia/commons/test_" + suffix + ".jpg",
			Identifier: 998877 + id,
			Width:      1920,
			Height:     1080,
		},
		InLanguage: model.RawLanguage{
			Identifier: "es",
		},
		Infoboxes:  "{{Infobox|name=Test}}",
		IsPartOf:   "https://es.wikipedia.org",
		License:    "CC BY-SA 3.0",
		MainEntity: "Q42",
		Name:       "Article " + suffix,
		References: "https://example.com/ref1",
		Sections:   "== Section 1 ==\nContent of section 1 " + suffix,
		Tables:     "{| class=\"wikitable\"\n| test\n|}",
		URL:        "https://es.wikipedia.org/wiki/Article_" + suffix,
		Version:    "1.0.0",
	}
}

func TestExternal_RawArticleBatch(t *testing.T) {
	articles := []model.RawArticle{
		sampleRawArticle("1", 101),
		sampleRawArticle("2", 102),
		sampleRawArticle("3", 103),
	}

	var buf bytes.Buffer
	err := external.WriteArticleBatch(&buf, articles)
	if err != nil {
		t.Fatalf("WriteArticleBatch failed: %v", err)
	}

	msgType, err := external.ReadMsgType(&buf)
	if err != nil {
		t.Fatalf("ReadMsgType failed: %v", err)
	}
	if msgType != external.MsgArticleBatch {
		t.Fatalf("Expected MsgArticleBatch, got %v", msgType)
	}

	received, err := external.ReadArticleBatch(&buf)
	if err != nil {
		t.Fatalf("ReadArticleBatch failed: %v", err)
	}

	if len(received) != len(articles) {
		t.Fatalf("Expected %d articles, got %d", len(articles), len(received))
	}

	for i := range articles {
		expected := articles[i]
		actual := received[i]

		if actual.Identifier != expected.Identifier {
			t.Errorf("[%d] Identifier mismatch: expected %d, got %d", i, expected.Identifier, actual.Identifier)
		}
		if actual.URL != expected.URL {
			t.Errorf("[%d] URL mismatch: expected %q, got %q", i, expected.URL, actual.URL)
		}
		if actual.Name != expected.Name {
			t.Errorf("[%d] Name mismatch: expected %q, got %q", i, expected.Name, actual.Name)
		}
		if actual.DateCreated != expected.DateCreated {
			t.Errorf("[%d] DateCreated mismatch: expected %q, got %q", i, expected.DateCreated, actual.DateCreated)
		}
		if actual.DateModified != expected.DateModified {
			t.Errorf("[%d] DateModified mismatch: expected %q, got %q", i, expected.DateModified, actual.DateModified)
		}
		if actual.Description != expected.Description {
			t.Errorf("[%d] Description mismatch: expected %q, got %q", i, expected.Description, actual.Description)
		}
		if actual.Event != expected.Event {
			t.Errorf("[%d] Event mismatch: expected %q, got %q", i, expected.Event, actual.Event)
		}
		if actual.Image.ContentURL != expected.Image.ContentURL {
			t.Errorf("[%d] Image.ContentURL mismatch: expected %q, got %q", i, expected.Image.ContentURL, actual.Image.ContentURL)
		}
		if actual.Image.Identifier != expected.Image.Identifier {
			t.Errorf("[%d] Image.Identifier mismatch: expected %d, got %d", i, expected.Image.Identifier, actual.Image.Identifier)
		}
		if actual.Image.Width != expected.Image.Width {
			t.Errorf("[%d] Image.Width mismatch: expected %d, got %d", i, expected.Image.Width, actual.Image.Width)
		}
		if actual.Image.Height != expected.Image.Height {
			t.Errorf("[%d] Image.Height mismatch: expected %d, got %d", i, expected.Image.Height, actual.Image.Height)
		}
		if actual.InLanguage.Identifier != expected.InLanguage.Identifier {
			t.Errorf("[%d] InLanguage.Identifier mismatch: expected %q, got %q", i, expected.InLanguage.Identifier, actual.InLanguage.Identifier)
		}
		if actual.Infoboxes != expected.Infoboxes {
			t.Errorf("[%d] Infoboxes mismatch: expected %q, got %q", i, expected.Infoboxes, actual.Infoboxes)
		}
		if actual.IsPartOf != expected.IsPartOf {
			t.Errorf("[%d] IsPartOf mismatch: expected %q, got %q", i, expected.IsPartOf, actual.IsPartOf)
		}
		if actual.License != expected.License {
			t.Errorf("[%d] License mismatch: expected %q, got %q", i, expected.License, actual.License)
		}
		if actual.MainEntity != expected.MainEntity {
			t.Errorf("[%d] MainEntity mismatch: expected %q, got %q", i, expected.MainEntity, actual.MainEntity)
		}
		if actual.References != expected.References {
			t.Errorf("[%d] References mismatch: expected %q, got %q", i, expected.References, actual.References)
		}
		if actual.Sections != expected.Sections {
			t.Errorf("[%d] Sections mismatch: expected %q, got %q", i, expected.Sections, actual.Sections)
		}
		if actual.Tables != expected.Tables {
			t.Errorf("[%d] Tables mismatch: expected %q, got %q", i, expected.Tables, actual.Tables)
		}
		if actual.Version != expected.Version {
			t.Errorf("[%d] Version mismatch: expected %q, got %q", i, expected.Version, actual.Version)
		}
		if actual.Abstract != expected.Abstract {
			t.Errorf("[%d] Abstract mismatch: expected %q, got %q", i, expected.Abstract, actual.Abstract)
		}
	}
}

func TestExternal_ToArticleProjection(t *testing.T) {
	raw := sampleRawArticle("test", 12345)
	art := raw.ToArticle()

	if art.URL != raw.URL {
		t.Errorf("URL mismatch: expected %q, got %q", raw.URL, art.URL)
	}
	if art.Name != raw.Name {
		t.Errorf("Name mismatch: expected %q, got %q", raw.Name, art.Name)
	}
	if art.DateModified != raw.DateModified {
		t.Errorf("DateModified mismatch: expected %q, got %q", raw.DateModified, art.DateModified)
	}
	if art.Language != raw.InLanguage.Identifier {
		t.Errorf("Language mismatch: expected %q, got %q", raw.InLanguage.Identifier, art.Language)
	}
	if art.Sections != raw.Sections {
		t.Errorf("Sections mismatch: expected %q, got %q", raw.Sections, art.Sections)
	}
	if art.ImageURL != raw.Image.ContentURL {
		t.Errorf("ImageURL mismatch: expected %q, got %q", raw.Image.ContentURL, art.ImageURL)
	}
	if art.Abstract != raw.Abstract {
		t.Errorf("Abstract mismatch: expected %q, got %q", raw.Abstract, art.Abstract)
	}
}

func TestExternal_EmptyBatch(t *testing.T) {
	var buf bytes.Buffer
	err := external.WriteArticleBatch(&buf, []model.RawArticle{})
	if err != nil {
		t.Fatalf("WriteArticleBatch failed: %v", err)
	}

	msgType, err := external.ReadMsgType(&buf)
	if err != nil {
		t.Fatalf("ReadMsgType failed: %v", err)
	}
	if msgType != external.MsgArticleBatch {
		t.Fatalf("Expected MsgArticleBatch, got %v", msgType)
	}

	received, err := external.ReadArticleBatch(&buf)
	if err != nil {
		t.Fatalf("ReadArticleBatch failed: %v", err)
	}
	if len(received) != 0 {
		t.Fatalf("Expected 0 articles, got %d", len(received))
	}
}

func TestExternal_ControlMessages(t *testing.T) {
	var buf bytes.Buffer

	// Ack
	if err := external.WriteAck(&buf); err != nil {
		t.Fatalf("WriteAck error: %v", err)
	}
	msgType, err := external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgAck {
		t.Fatalf("ReadMsgType for Ack failed: %v, %v", msgType, err)
	}

	// EndOfRecords
	if err := external.WriteEndOfRecords(&buf, 12); err != nil {
		t.Fatalf("WriteEndOfRecords error: %v", err)
	}
	msgType, err = external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgEndOfRecords {
		t.Fatalf("ReadMsgType for EndOfRecords failed: %v, %v", msgType, err)
	}
	if total, err := external.ReadEndOfRecords(&buf); err != nil || total != 12 {
		t.Fatalf("ReadEndOfRecords failed: total=%d, err=%v", total, err)
	}

	// EndOfQuery
	if err := external.WriteEndOfQuery(&buf, 3); err != nil {
		t.Fatalf("WriteEndOfQuery error: %v", err)
	}
	msgType, err = external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgEndOfQuery {
		t.Fatalf("ReadMsgType for EndOfQuery failed: %v, %v", msgType, err)
	}
	queryID, err := external.ReadEndOfQuery(&buf)
	if err != nil || queryID != 3 {
		t.Fatalf("ReadEndOfQuery failed: %v, %v", queryID, err)
	}

	// EndOfClient
	if err := external.WriteEndOfClient(&buf); err != nil {
		t.Fatalf("WriteEndOfClient error: %v", err)
	}
	msgType, err = external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgEndOfClient {
		t.Fatalf("ReadMsgType for EndOfClient failed: %v, %v", msgType, err)
	}
}

func TestExternal_QueryResults(t *testing.T) {
	var buf bytes.Buffer

	// Q1
	q1 := &model.Q1Result{URL: "https://example.com/1", DateModified: "2024-01-01"}
	if err := external.WriteResultQ1(&buf, q1); err != nil {
		t.Fatalf("WriteResultQ1 error: %v", err)
	}
	msgType, err := external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgResultQ1 {
		t.Fatalf("ReadMsgType Q1 failed: %v, %v", msgType, err)
	}
	r1, err := external.ReadResultQ1(&buf)
	if err != nil || *r1 != *q1 {
		t.Fatalf("ReadResultQ1 failed: %v, %v", r1, err)
	}

	// Q2
	q2 := &model.Q2Result{Name: "Art", URL: "https://example.com/2", ImageBytes: []byte{0xFF, 0xD8, 0xFF, 0xE0}}
	if err := external.WriteResultQ2(&buf, q2); err != nil {
		t.Fatalf("WriteResultQ2 error: %v", err)
	}
	msgType, err = external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgResultQ2 {
		t.Fatalf("ReadMsgType Q2 failed: %v, %v", msgType, err)
	}
	r2, err := external.ReadResultQ2(&buf)
	if err != nil || r2.Name != q2.Name || r2.URL != q2.URL || !bytes.Equal(r2.ImageBytes, q2.ImageBytes) {
		t.Fatalf("ReadResultQ2 failed: %v, %v", r2, err)
	}

	// Q3
	q3 := &model.Q3Result{Word: "supercalifragilistic"}
	if err := external.WriteResultQ3(&buf, q3); err != nil {
		t.Fatalf("WriteResultQ3 error: %v", err)
	}
	msgType, err = external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgResultQ3 {
		t.Fatalf("ReadMsgType Q3 failed: %v, %v", msgType, err)
	}
	r3, err := external.ReadResultQ3(&buf)
	if err != nil || *r3 != *q3 {
		t.Fatalf("ReadResultQ3 failed: %v, %v", r3, err)
	}

	// Q4
	q4 := &model.Q4Result{Word: "test", Count: 42}
	if err := external.WriteResultQ4(&buf, q4); err != nil {
		t.Fatalf("WriteResultQ4 error: %v", err)
	}
	msgType, err = external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgResultQ4 {
		t.Fatalf("ReadMsgType Q4 failed: %v, %v", msgType, err)
	}
	r4, err := external.ReadResultQ4(&buf)
	if err != nil || *r4 != *q4 {
		t.Fatalf("ReadResultQ4 failed: %v, %v", r4, err)
	}

	// Q4Top
	q4top := []model.Q4Result{
		{Word: "first", Count: 100},
		{Word: "second", Count: 50},
	}
	if err := external.WriteResultQ4Top(&buf, q4top); err != nil {
		t.Fatalf("WriteResultQ4Top error: %v", err)
	}
	msgType, err = external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgResultQ4Top {
		t.Fatalf("ReadMsgType Q4Top failed: %v, %v", msgType, err)
	}
	r4top, err := external.ReadResultQ4Top(&buf)
	if err != nil || len(r4top) != 2 || r4top[0] != q4top[0] || r4top[1] != q4top[1] {
		t.Fatalf("ReadResultQ4Top failed: %v, %v", r4top, err)
	}

	// Q5
	q5 := &model.Q5Result{URL: "https://example.com/5", WordCount: 1500}
	if err := external.WriteResultQ5(&buf, q5); err != nil {
		t.Fatalf("WriteResultQ5 error: %v", err)
	}
	msgType, err = external.ReadMsgType(&buf)
	if err != nil || msgType != external.MsgResultQ5 {
		t.Fatalf("ReadMsgType Q5 failed: %v, %v", msgType, err)
	}
	r5, err := external.ReadResultQ5(&buf)
	if err != nil || *r5 != *q5 {
		t.Fatalf("ReadResultQ5 failed: %v, %v", r5, err)
	}
}

func TestExternal_RouterSignaling(t *testing.T) {
	var buf bytes.Buffer

	// 1. Request Gateway
	clientReqID := "client-uuid-9876"
	if err := external.WriteRouterRequestGateway(&buf, clientReqID); err != nil {
		t.Fatalf("WriteRouterRequestGateway failed: %v", err)
	}

	msgType, err := external.ReadMsgType(&buf)
	if err != nil {
		t.Fatalf("ReadMsgType failed: %v", err)
	}
	if msgType != external.MsgRouterRequestGateway {
		t.Fatalf("Expected MsgRouterRequestGateway, got %v", msgType)
	}

	readReqID, err := external.ReadRouterRequestGateway(&buf)
	if err != nil {
		t.Fatalf("ReadRouterRequestGateway failed: %v", err)
	}
	if readReqID != clientReqID {
		t.Fatalf("Request clientID mismatch: expected %q, got %q", clientReqID, readReqID)
	}

	// 2. Response Gateway
	assignedHost := "gateway_1"
	assignedPort := uint32(8001)
	assignedClientID := "gw1:client-uuid-9876"

	buf.Reset()
	if err := external.WriteRouterResponseGateway(&buf, assignedHost, assignedPort, assignedClientID); err != nil {
		t.Fatalf("WriteRouterResponseGateway failed: %v", err)
	}

	msgType, err = external.ReadMsgType(&buf)
	if err != nil {
		t.Fatalf("ReadMsgType failed: %v", err)
	}
	if msgType != external.MsgRouterResponseGateway {
		t.Fatalf("Expected MsgRouterResponseGateway, got %v", msgType)
	}

	h, p, cid, err := external.ReadRouterResponseGateway(&buf)
	if err != nil {
		t.Fatalf("ReadRouterResponseGateway failed: %v", err)
	}
	if h != assignedHost || p != assignedPort || cid != assignedClientID {
		t.Fatalf("RouterResponse mismatch: got (%q, %d, %q), expected (%q, %d, %q)", h, p, cid, assignedHost, assignedPort, assignedClientID)
	}
}

func TestExternal_ClientHandshake(t *testing.T) {
	var buf bytes.Buffer
	clientID := "gateway_1:client-xyz-12345"

	if err := external.WriteClientHandshake(&buf, clientID); err != nil {
		t.Fatalf("WriteClientHandshake failed: %v", err)
	}

	msgType, err := external.ReadMsgType(&buf)
	if err != nil {
		t.Fatalf("ReadMsgType failed: %v", err)
	}
	if msgType != external.MsgClientHandshake {
		t.Fatalf("Expected MsgClientHandshake, got %v", msgType)
	}

	readID, err := external.ReadClientHandshake(&buf)
	if err != nil {
		t.Fatalf("ReadClientHandshake failed: %v", err)
	}
	if readID != clientID {
		t.Fatalf("Expected clientID %q, got %q", clientID, readID)
	}
}

func TestExternal_RouterTransactionalProbe(t *testing.T) {
	var buf bytes.Buffer

	if err := external.WriteRouterRequestGateway(&buf, "c1", 1048576); err != nil {
		t.Fatalf("WriteRouterRequestGateway with load failed: %v", err)
	}
	mt, err := external.ReadMsgType(&buf)
	if err != nil || mt != external.MsgRouterRequestGateway {
		t.Fatalf("ReadMsgType failed: %v, %v", mt, err)
	}
	cid, est, err := external.ReadRouterRequestGatewayWithLoad(&buf)
	if err != nil || cid != "c1" || est != 1048576 {
		t.Fatalf("ReadRouterRequestGatewayWithLoad = (%q, %d, %v), want (c1, 1048576, nil)", cid, est, err)
	}

	buf.Reset()
	if err := external.WriteRouterStatusResponse(&buf, 524288, 3); err != nil {
		t.Fatalf("WriteRouterStatusResponse failed: %v", err)
	}
	mt, err = external.ReadMsgType(&buf)
	if err != nil || mt != external.MsgRouterStatusResponse {
		t.Fatalf("ReadMsgType status response failed: %v, %v", mt, err)
	}
	rem, act, err := external.ReadRouterStatusResponse(&buf)
	if err != nil || rem != 524288 || act != 3 {
		t.Fatalf("ReadRouterStatusResponse = (%d, %d, %v), want (524288, 3, nil)", rem, act, err)
	}

	buf.Reset()
	if err := external.WriteRouterProbeDecision(&buf, true, "gw1:c1", 1048576); err != nil {
		t.Fatalf("WriteRouterProbeDecision failed: %v", err)
	}
	mt, err = external.ReadMsgType(&buf)
	if err != nil || mt != external.MsgRouterProbeDecision {
		t.Fatalf("ReadMsgType probe decision failed: %v, %v", mt, err)
	}
	commit, dCid, dEst, err := external.ReadRouterProbeDecision(&buf)
	if err != nil || !commit || dCid != "gw1:c1" || dEst != 1048576 {
		t.Fatalf("ReadRouterProbeDecision = (%v, %q, %d, %v)", commit, dCid, dEst, err)
	}
}

func TestExternal_BatchSeqAndEndOfRecordsTotal(t *testing.T) {
	var buf bytes.Buffer
	arts := []model.RawArticle{sampleRawArticle("seq", 7)}

	if err := external.WriteArticleBatchWithSeq(&buf, 42, arts, 4096); err != nil {
		t.Fatalf("WriteArticleBatchWithSeq failed: %v", err)
	}
	mt, err := external.ReadMsgType(&buf)
	if err != nil || mt != external.MsgArticleBatch {
		t.Fatalf("ReadMsgType = (%v, %v), want MsgArticleBatch", mt, err)
	}
	gotArts, diskBytes, seq, err := external.ReadArticleBatchWithSeq(&buf)
	if err != nil || len(gotArts) != 1 || diskBytes != 4096 || seq != 42 {
		t.Fatalf("ReadArticleBatchWithSeq = (%d arts, disk=%d, seq=%d, err=%v)", len(gotArts), diskBytes, seq, err)
	}

	buf.Reset()
	if err := external.WriteEndOfRecords(&buf, 1471); err != nil {
		t.Fatalf("WriteEndOfRecords failed: %v", err)
	}
	mt, err = external.ReadMsgType(&buf)
	if err != nil || mt != external.MsgEndOfRecords {
		t.Fatalf("ReadMsgType = (%v, %v), want MsgEndOfRecords", mt, err)
	}
	total, err := external.ReadEndOfRecords(&buf)
	if err != nil || total != 1471 {
		t.Fatalf("ReadEndOfRecords = (%d, %v), want (1471, nil)", total, err)
	}

	buf.Reset()
	payload := []byte("encoded-q1-rows")
	if err := external.WriteResultBatch(&buf, 1, 2, 7, payload); err != nil {
		t.Fatalf("WriteResultBatch failed: %v", err)
	}
	mt, err = external.ReadMsgType(&buf)
	if err != nil || mt != external.MsgResultBatch {
		t.Fatalf("ReadMsgType = (%v, %v), want MsgResultBatch", mt, err)
	}
	qid, pid, bseq, gotPayload, err := external.ReadResultBatch(&buf)
	if err != nil || qid != 1 || pid != 2 || bseq != 7 || string(gotPayload) != string(payload) {
		t.Fatalf("ReadResultBatch = (%d, %d, %d, %q, %v)", qid, pid, bseq, gotPayload, err)
	}
}


