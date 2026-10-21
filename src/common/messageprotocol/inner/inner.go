package inner

import (
	"fmt"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
)

// Message type identifiers for inner binary protocol.
const (
	InnerMsgArticlesBatch      byte = 0x01
	InnerMsgBioBatch           byte = 0x02
	InnerMsgImageDownloadBatch byte = 0x03
	InnerMsgAbstractBatch      byte = 0x04
	InnerMsgWordsBatch         byte = 0x05
	InnerMsgSplitWordsBatch    byte = 0x06
	InnerMsgSumQ4Batch         byte = 0x07
	InnerMsgTop20LocalBatch    byte = 0x08
	InnerMsgCountWordsBatch    byte = 0x09
	InnerMsgSumQ5Partial       byte = 0x0A
	InnerMsgAverageBroadcast   byte = 0x0B
	InnerMsgQueryResult        byte = 0x0C
	InnerMsgStageEOF           byte = 0x0D
)

// Articles Batch (Gateway -> Articles queue -> Parser)

// SerializeArticlesBatch serializes a batch of articles in binary format.
func SerializeArticlesBatch(clientID string, articles []model.Article, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgArticlesBatch)
	w.WriteString(clientID)
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(articles)))

	for _, art := range articles {
		w.WriteString(art.URL)
		w.WriteString(art.Name)
		w.WriteString(art.DateModified)
		w.WriteString(art.Language)
		w.WriteString(art.Sections)
		w.WriteString(art.ImageURL)
		w.WriteString(art.Abstract)
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeArticlesBatch extracts articles from a binary middleware message.
func DeserializeArticlesBatch(message *middleware.Message) (string, []model.Article, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", nil, false, err
	}
	if msgType != InnerMsgArticlesBatch {
		return "", nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgArticlesBatch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", nil, false, err
	}

	articles := make([]model.Article, count)
	for i := 0; i < int(count); i++ {
		url, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		name, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		date, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		lang, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		sec, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		img, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		abs, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}

		articles[i] = model.Article{
			URL:          url,
			Name:         name,
			DateModified: date,
			Language:     lang,
			Sections:     sec,
			ImageURL:     img,
			Abstract:     abs,
		}
	}

	return clientID, articles, isEOF, nil
}

// Bio Batch (Parser -> Bio queue -> FilterBio)

// SerializeBioBatch serializes bio candidate items in binary format.
func SerializeBioBatch(clientID string, items []BioItem, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgBioBatch)
	w.WriteString(clientID)
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.Name)
		w.WriteString(item.URL)
		w.WriteString(item.ImageURL)
		w.WriteString(item.Sections)
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeBioBatch extracts bio items from a binary middleware message.
func DeserializeBioBatch(message *middleware.Message) (string, []BioItem, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", nil, false, err
	}
	if msgType != InnerMsgBioBatch {
		return "", nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgBioBatch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", nil, false, err
	}

	items := make([]BioItem, count)
	for i := 0; i < int(count); i++ {
		name, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		url, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		img, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		sec, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}

		items[i] = BioItem{
			Name:     name,
			URL:      url,
			ImageURL: img,
			Sections: sec,
		}
	}

	return clientID, items, isEOF, nil
}

// Image Download Batch (FilterBio -> Images queue -> ImageDownloader)

// SerializeImageDownloadBatch serializes biography articles in binary format.
func SerializeImageDownloadBatch(clientID string, items []ImageDownloadItem, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgImageDownloadBatch)
	w.WriteString(clientID)
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.Name)
		w.WriteString(item.URL)
		w.WriteString(item.ImageURL)
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeImageDownloadBatch extracts image download items from a binary middleware message.
func DeserializeImageDownloadBatch(message *middleware.Message) (string, []ImageDownloadItem, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", nil, false, err
	}
	if msgType != InnerMsgImageDownloadBatch {
		return "", nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgImageDownloadBatch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", nil, false, err
	}

	items := make([]ImageDownloadItem, count)
	for i := 0; i < int(count); i++ {
		name, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		url, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		img, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}

		items[i] = ImageDownloadItem{
			Name:     name,
			URL:      url,
			ImageURL: img,
		}
	}

	return clientID, items, isEOF, nil
}

// Abstract Batch (Parser -> Abstract queue -> Tokenizer)

// SerializeAbstractBatch serializes articles with abstracts in binary format.
func SerializeAbstractBatch(clientID string, items []AbstractItem, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgAbstractBatch)
	w.WriteString(clientID)
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.URL)
		w.WriteString(item.Language)
		w.WriteString(item.DateModified)
		w.WriteString(item.Abstract)
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeAbstractBatch extracts abstract items from a binary middleware message.
func DeserializeAbstractBatch(message *middleware.Message) (string, []AbstractItem, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", nil, false, err
	}
	if msgType != InnerMsgAbstractBatch {
		return "", nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgAbstractBatch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", nil, false, err
	}

	items := make([]AbstractItem, count)
	for i := 0; i < int(count); i++ {
		url, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		lang, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		date, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		abs, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}

		items[i] = AbstractItem{
			URL:          url,
			Language:     lang,
			DateModified: date,
			Abstract:     abs,
		}
	}

	return clientID, items, isEOF, nil
}

// Words Batch (Tokenizer -> Words exchange fanout -> Q3, Q4, Q5)

// SerializeWordsBatch serializes tokenized articles in binary format.
func SerializeWordsBatch(clientID string, items []TokenizedArticle, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgWordsBatch)
	w.WriteString(clientID)
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.URL)
		w.WriteString(item.Language)
		w.WriteString(item.DateModified)
		w.WriteUint32(uint32(len(item.Words)))
		for _, word := range item.Words {
			w.WriteString(word)
		}
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeWordsBatch extracts tokenized articles from a binary middleware message.
func DeserializeWordsBatch(message *middleware.Message) (string, []TokenizedArticle, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", nil, false, err
	}
	if msgType != InnerMsgWordsBatch {
		return "", nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgWordsBatch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", nil, false, err
	}

	items := make([]TokenizedArticle, count)
	for i := 0; i < int(count); i++ {
		url, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		lang, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		date, err := r.ReadString()
		if err != nil {
			return "", nil, false, err
		}
		wordsCount, err := r.ReadUint32()
		if err != nil {
			return "", nil, false, err
		}

		words := make([]string, wordsCount)
		for j := 0; j < int(wordsCount); j++ {
			w, err := r.ReadString()
			if err != nil {
				return "", nil, false, err
			}
			words[j] = w
		}

		items[i] = TokenizedArticle{
			URL:          url,
			Language:     lang,
			DateModified: date,
			Words:        words,
		}
	}

	return clientID, items, isEOF, nil
}

// Split Words Batch (SplitWords -> split_words exchange -> WordsShared)

// SerializeSplitWordsBatch serializes partitioned words in binary format.
func SerializeSplitWordsBatch(clientID string, partition int, pairs []WordLanguagesPair, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgSplitWordsBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(partition))
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(pairs)))

	for _, p := range pairs {
		w.WriteString(p.Word)
		w.WriteUint32(uint32(len(p.Languages)))
		for _, l := range p.Languages {
			w.WriteString(l)
		}
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeSplitWordsBatch extracts split word pairs from a binary middleware message.
func DeserializeSplitWordsBatch(message *middleware.Message) (string, int, []WordLanguagesPair, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", 0, nil, false, err
	}
	if msgType != InnerMsgSplitWordsBatch {
		return "", 0, nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgSplitWordsBatch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", 0, nil, false, err
	}
	part, err := r.ReadUint32()
	if err != nil {
		return "", 0, nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", 0, nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", 0, nil, false, err
	}

	pairs := make([]WordLanguagesPair, count)
	for i := 0; i < int(count); i++ {
		word, err := r.ReadString()
		if err != nil {
			return "", 0, nil, false, err
		}
		langsCount, err := r.ReadUint32()
		if err != nil {
			return "", 0, nil, false, err
		}
		langs := make([]string, langsCount)
		for j := 0; j < int(langsCount); j++ {
			l, err := r.ReadString()
			if err != nil {
				return "", 0, nil, false, err
			}
			langs[j] = l
		}

		pairs[i] = WordLanguagesPair{
			Word:      word,
			Languages: langs,
		}
	}

	return clientID, int(part), pairs, isEOF, nil
}

// Sum Q4 Batch (SumQ4 -> sum_partials exchange -> Top20Reducer)

// SerializeSumQ4Batch serializes partitioned word counts in binary format.
func SerializeSumQ4Batch(clientID string, partition int, counts []WordCountPair, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgSumQ4Batch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(partition))
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(counts)))

	for _, c := range counts {
		w.WriteString(c.Word)
		w.WriteUint32(c.Count)
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeSumQ4Batch extracts word count pairs from a binary middleware message.
func DeserializeSumQ4Batch(message *middleware.Message) (string, int, []WordCountPair, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", 0, nil, false, err
	}
	if msgType != InnerMsgSumQ4Batch {
		return "", 0, nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgSumQ4Batch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", 0, nil, false, err
	}
	part, err := r.ReadUint32()
	if err != nil {
		return "", 0, nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", 0, nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", 0, nil, false, err
	}

	counts := make([]WordCountPair, count)
	for i := 0; i < int(count); i++ {
		word, err := r.ReadString()
		if err != nil {
			return "", 0, nil, false, err
		}
		c, err := r.ReadUint32()
		if err != nil {
			return "", 0, nil, false, err
		}
		counts[i] = WordCountPair{
			Word:  word,
			Count: c,
		}
	}

	return clientID, int(part), counts, isEOF, nil
}

// Top 20 Local Batch (Top20Reducer -> top20_parcial queue -> Top20Joiner)

// SerializeTop20LocalBatch serializes the local top 20 in binary format.
func SerializeTop20LocalBatch(clientID string, partition int, items []model.Q4Result, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgTop20LocalBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(partition))
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.Word)
		w.WriteUint32(item.Count)
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeTop20LocalBatch extracts local top 20 items from a binary middleware message.
func DeserializeTop20LocalBatch(message *middleware.Message) (string, int, []model.Q4Result, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", 0, nil, false, err
	}
	if msgType != InnerMsgTop20LocalBatch {
		return "", 0, nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgTop20LocalBatch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", 0, nil, false, err
	}
	part, err := r.ReadUint32()
	if err != nil {
		return "", 0, nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", 0, nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", 0, nil, false, err
	}

	items := make([]model.Q4Result, count)
	for i := 0; i < int(count); i++ {
		word, err := r.ReadString()
		if err != nil {
			return "", 0, nil, false, err
		}
		c, err := r.ReadUint32()
		if err != nil {
			return "", 0, nil, false, err
		}
		items[i] = model.Q4Result{
			Word:  word,
			Count: c,
		}
	}

	return clientID, int(part), items, isEOF, nil
}

// Count Words Batch (CountWords -> 2020 / 2021 queues)

// SerializeCountWordsBatch serializes word counts in binary format.
func SerializeCountWordsBatch(clientID string, period string, items []CountWordsPair, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgCountWordsBatch)
	w.WriteString(clientID)
	w.WriteString(period)
	w.WriteBool(isEOF)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.URL)
		w.WriteUint32(item.WordCount)
	}

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeCountWordsBatch extracts word counts from a binary middleware message.
func DeserializeCountWordsBatch(message *middleware.Message) (string, string, []CountWordsPair, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", "", nil, false, err
	}
	if msgType != InnerMsgCountWordsBatch {
		return "", "", nil, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgCountWordsBatch)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", "", nil, false, err
	}
	period, err := r.ReadString()
	if err != nil {
		return "", "", nil, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", "", nil, false, err
	}
	count, err := r.ReadUint32()
	if err != nil {
		return "", "", nil, false, err
	}

	items := make([]CountWordsPair, count)
	for i := 0; i < int(count); i++ {
		url, err := r.ReadString()
		if err != nil {
			return "", "", nil, false, err
		}
		cnt, err := r.ReadUint32()
		if err != nil {
			return "", "", nil, false, err
		}
		items[i] = CountWordsPair{
			URL:       url,
			WordCount: cnt,
		}
	}

	return clientID, period, items, isEOF, nil
}

// Sum Q5 Partial (SumQ5 -> agg queue -> AverageJoiner)

// SerializeSumQ5Partial serializes partial word sum in binary format.
func SerializeSumQ5Partial(clientID string, replicaID int, sum int64, count int64, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgSumQ5Partial)
	w.WriteString(clientID)
	w.WriteUint32(uint32(replicaID))
	w.WriteBool(isEOF)
	w.WriteInt64(sum)
	w.WriteInt64(count)

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeSumQ5Partial extracts partial sum from a binary middleware message.
func DeserializeSumQ5Partial(message *middleware.Message) (string, int, int64, int64, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", 0, 0, 0, false, err
	}
	if msgType != InnerMsgSumQ5Partial {
		return "", 0, 0, 0, false, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgSumQ5Partial)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", 0, 0, 0, false, err
	}
	replicaID, err := r.ReadUint32()
	if err != nil {
		return "", 0, 0, 0, false, err
	}
	isEOF, err := r.ReadBool()
	if err != nil {
		return "", 0, 0, 0, false, err
	}
	sum, err := r.ReadInt64()
	if err != nil {
		return "", 0, 0, 0, false, err
	}
	count, err := r.ReadInt64()
	if err != nil {
		return "", 0, 0, 0, false, err
	}

	return clientID, int(replicaID), sum, count, isEOF, nil
}

// Average Broadcast (AverageJoiner -> promedio fanout -> FilterQ5)

// SerializeAverageBroadcast serializes computed average in binary format.
func SerializeAverageBroadcast(clientID string, average float64) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgAverageBroadcast)
	w.WriteString(clientID)
	w.WriteFloat64(average)

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeAverageBroadcast extracts global average from a binary middleware message.
func DeserializeAverageBroadcast(message *middleware.Message) (string, float64, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", 0, err
	}
	if msgType != InnerMsgAverageBroadcast {
		return "", 0, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgAverageBroadcast)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", 0, err
	}
	avg, err := r.ReadFloat64()
	if err != nil {
		return "", 0, err
	}

	return clientID, avg, nil
}

// Query Results (Any Worker -> results exchange -> Gateway)

// SerializeQueryResult serializes query result to results exchange in binary format.
func SerializeQueryResult(clientID string, queryID model.QueryID, isEnd bool, payload string) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgQueryResult)
	w.WriteString(clientID)
	w.WriteUint32(uint32(queryID))
	w.WriteBool(isEnd)
	w.WriteString(payload)

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeQueryResult extracts a query result from a binary middleware message.
func DeserializeQueryResult(message *middleware.Message) (string, model.QueryID, bool, string, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", 0, false, "", err
	}
	if msgType != InnerMsgQueryResult {
		return "", 0, false, "", fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgQueryResult)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", 0, false, "", err
	}
	qID, err := r.ReadUint32()
	if err != nil {
		return "", 0, false, "", err
	}
	isEnd, err := r.ReadBool()
	if err != nil {
		return "", 0, false, "", err
	}
	payload, err := r.ReadString()
	if err != nil {
		return "", 0, false, "", err
	}

	return clientID, model.QueryID(qID), isEnd, payload, nil
}

// Stage EOF / Control Synchronization

// SerializeStageEOF serializes EOF coordination message in binary format.
func SerializeStageEOF(clientID string, stage string, replicaID int, totalReplicas int) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgStageEOF)
	w.WriteString(clientID)
	w.WriteString(stage)
	w.WriteUint32(uint32(replicaID))
	w.WriteUint32(uint32(totalReplicas))

	return &middleware.Message{Body: string(w.Bytes())}, nil
}

// DeserializeStageEOF extracts stage EOF information from a binary middleware message.
func DeserializeStageEOF(message *middleware.Message) (string, string, int, int, error) {
	r := newBinaryReader([]byte(message.Body))
	msgType, err := r.ReadByte()
	if err != nil {
		return "", "", 0, 0, err
	}
	if msgType != InnerMsgStageEOF {
		return "", "", 0, 0, fmt.Errorf("unexpected message type %02x, expected %02x", msgType, InnerMsgStageEOF)
	}

	clientID, err := r.ReadString()
	if err != nil {
		return "", "", 0, 0, err
	}
	stage, err := r.ReadString()
	if err != nil {
		return "", "", 0, 0, err
	}
	replicaID, err := r.ReadUint32()
	if err != nil {
		return "", "", 0, 0, err
	}
	totalReplicas, err := r.ReadUint32()
	if err != nil {
		return "", "", 0, 0, err
	}

	return clientID, stage, int(replicaID), int(totalReplicas), nil
}
