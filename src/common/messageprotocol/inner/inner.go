package inner

import (
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
)

// Message type identifiers for inner binary protocol.
const (
	InnerMsgArticlesBatch       byte = 0x01
	InnerMsgBioBatch            byte = 0x02
	InnerMsgImageDownloadBatch  byte = 0x03
	InnerMsgAbstractItem        byte = 0x04
	InnerMsgWordsBatch          byte = 0x05
	InnerMsgSplitWordsBatch     byte = 0x06
	InnerMsgSumQ4Batch          byte = 0x07
	InnerMsgTop20LocalBatch     byte = 0x08
	InnerMsgCountWordsBatch     byte = 0x09
	InnerMsgSumQ5Partial        byte = 0x0A
	InnerMsgAverageBroadcast    byte = 0x0B
	InnerMsgQueryResult         byte = 0x0C
	InnerMsgStageEOF            byte = 0x0D
	InnerMsgWordItem            byte = 0x0E
	InnerMsgParsedArticle       byte = 0x0F
	InnerMsgParsedArticlesBatch byte = 0x10
	InnerMsgParsedEOF           byte = 0x11
	InnerMsgCountWordsSum       byte = 0x12
	InnerMsgDownloadPause       byte = 0x13
)

// MessageType returns the type identifier of a message, so a consumer that receives
// several types on the same queue knows which deserializer to use. It returns 0 for an empty message.
func MessageType(message *middleware.Message) byte {
	if len(message.Body) == 0 {
		return 0
	}
	return message.Body[0]
}

// Articles Batch (Gateway -> Articles queue -> Parser)

// SerializeArticlesBatch serializes a batch of articles in binary format.
func SerializeArticlesBatch(clientID string, articles []model.Article, isEOF bool) (*middleware.Message, error) {
	return serializeArticlesBatch(clientID, articles, isEOF, 0, "")
}

// SerializeArticlesEOF serializes the end of a client's article stream in
// binary format. sourceID identifies the gateway that handled the client and
// expected is the total amount of batches it published for the client.
func SerializeArticlesEOF(clientID, sourceID string, expected uint32) (*middleware.Message, error) {
	return serializeArticlesBatch(clientID, nil, true, expected, sourceID)
}

func serializeArticlesBatch(clientID string, articles []model.Article, isEOF bool, expected uint32, sourceID string) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgArticlesBatch)
	w.WriteString(clientID)
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteString(sourceID)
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

	return w.ToMessage(), nil
}

// DeserializeArticlesBatch extracts articles and stream metadata from a binary
// middleware message. For EOF messages, expected and sourceID carry the
// announced batch total and the id of the producer that closed the stream.
func DeserializeArticlesBatch(message *middleware.Message) (string, []model.Article, bool, uint32, string, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgArticlesBatch); err != nil {
		return "", nil, false, 0, "", err
	}

	clientID := r.ReadString()
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	sourceID := r.ReadString()
	count := r.ReadUint32()

	articles := make([]model.Article, count)
	for i := 0; i < int(count); i++ {
		articles[i] = model.Article{
			URL:          r.ReadString(),
			Name:         r.ReadString(),
			DateModified: r.ReadString(),
			Language:     r.ReadString(),
			Sections:     r.ReadString(),
			ImageURL:     r.ReadString(),
			Abstract:     r.ReadString(),
		}
	}
	if err := r.Err(); err != nil {
		return "", nil, false, 0, "", err
	}
	return clientID, articles, isEOF, expected, sourceID, nil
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

	return w.ToMessage(), nil
}

// DeserializeBioBatch extracts bio items from a binary middleware message.
func DeserializeBioBatch(message *middleware.Message) (string, []BioItem, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgBioBatch); err != nil {
		return "", nil, false, err
	}

	clientID := r.ReadString()
	isEOF := r.ReadBool()
	count := r.ReadUint32()

	items := make([]BioItem, count)
	for i := 0; i < int(count); i++ {
		items[i] = BioItem{
			Name:     r.ReadString(),
			URL:      r.ReadString(),
			ImageURL: r.ReadString(),
			Sections: r.ReadString(),
		}
	}
	if err := r.Err(); err != nil {
		return "", nil, false, err
	}
	return clientID, items, isEOF, nil
}

// Image Download Batch (FilterBio -> Images queue -> ImageDownloader)

// SerializeImageDownloadBatch serializes biography articles in binary format.
// origin is the FilterBio replica that sends it.
// expected is only meaningful when isEOF: the number of data batches sent for the client.
func SerializeImageDownloadBatch(clientID string, origin int, items []ImageDownloadItem, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgImageDownloadBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.Name)
		w.WriteString(item.URL)
		w.WriteString(item.ImageURL)
	}

	return w.ToMessage(), nil
}

// DeserializeImageDownloadBatch extracts image download items from a binary middleware message.
func DeserializeImageDownloadBatch(message *middleware.Message) (string, int, []ImageDownloadItem, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgImageDownloadBatch); err != nil {
		return "", 0, nil, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	count := r.ReadUint32()

	items := make([]ImageDownloadItem, count)
	for i := 0; i < int(count); i++ {
		items[i] = ImageDownloadItem{
			Name:     r.ReadString(),
			URL:      r.ReadString(),
			ImageURL: r.ReadString(),
		}
	}
	if err := r.Err(); err != nil {
		return "", 0, nil, false, 0, err
	}
	return clientID, origin, items, isEOF, expected, nil
}

// Abstract Item (Parser -> Abstract queue -> Tokenizer)

// SerializeAbstractItem serializes a single article abstract in binary format.
func SerializeAbstractItem(clientID string, item AbstractItem) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgAbstractItem)
	w.WriteString(clientID)
	w.WriteBool(false)
	w.WriteUint32(0)
	writeAbstractItem(w, item)

	return w.ToMessage(), nil
}

// SerializeAbstractEOF serializes the client's end of abstract stream in binary format.
// totalArticles is the amount of articles with abstract the client announced.
func SerializeAbstractEOF(clientID string, totalArticles uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgAbstractItem)
	w.WriteString(clientID)
	w.WriteBool(true)
	w.WriteUint32(totalArticles)

	return w.ToMessage(), nil
}

// DeserializeAbstractItem extracts a single abstract item from a binary middleware message.
func DeserializeAbstractItem(message *middleware.Message) (string, AbstractItem, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgAbstractItem); err != nil {
		return "", AbstractItem{}, false, 0, err
	}

	clientID := r.ReadString()
	isEOF := r.ReadBool()
	totalArticles := r.ReadUint32()

	var item AbstractItem
	if !isEOF {
		item = readAbstractItem(r)
	}
	if err := r.Err(); err != nil {
		return "", AbstractItem{}, false, 0, err
	}
	return clientID, item, isEOF, totalArticles, nil
}

func writeAbstractItem(w *binaryWriter, item AbstractItem) {
	w.WriteString(item.URL)
	w.WriteString(item.Language)
	w.WriteString(item.DateModified)
	w.WriteString(item.Abstract)
	w.WriteUint32(item.ArticleNumber)
	w.WriteUint32(item.TotalArticles)
}

func readAbstractItem(r *binaryReader) AbstractItem {
	return AbstractItem{
		URL:           r.ReadString(),
		Language:      r.ReadString(),
		DateModified:  r.ReadString(),
		Abstract:      r.ReadString(),
		ArticleNumber: r.ReadUint32(),
		TotalArticles: r.ReadUint32(),
	}
}

// Word Item (Tokenizer -> Words exchange fanout -> Q3, Q4, Q5)

// SerializeWordItem serializes a single tokenized word with its article and word numbering.
func SerializeWordItem(clientID string, item WordItem) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgWordItem)
	w.WriteString(clientID)
	w.WriteString(item.URL)
	w.WriteString(item.Language)
	w.WriteString(item.DateModified)
	w.WriteString(item.Word)
	w.WriteUint32(item.ArticleNumber)
	w.WriteUint32(item.TotalArticles)
	w.WriteUint32(item.WordNumber)
	w.WriteUint32(item.TotalWords)

	return w.ToMessage(), nil
}

// DeserializeWordItem extracts a single tokenized word from a binary middleware message.
func DeserializeWordItem(message *middleware.Message) (string, WordItem, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgWordItem); err != nil {
		return "", WordItem{}, err
	}

	clientID := r.ReadString()
	item := WordItem{
		URL:           r.ReadString(),
		Language:      r.ReadString(),
		DateModified:  r.ReadString(),
		Word:          r.ReadString(),
		ArticleNumber: r.ReadUint32(),
		TotalArticles: r.ReadUint32(),
		WordNumber:    r.ReadUint32(),
		TotalWords:    r.ReadUint32(),
	}

	if err := r.Err(); err != nil {
		return "", WordItem{}, err
	}
	return clientID, item, nil
}

// Words Batch (Tokenizer -> Words exchange fanout -> Q3, Q4, Q5)

// SerializeWordsBatch serializes tokenized articles in binary format.
// origin is the Tokenizer replica that sends it.
// expected is only meaningful when isEOF: the number of data batches sent for the client.
func SerializeWordsBatch(clientID string, origin int, items []TokenizedArticle, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgWordsBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.URL)
		w.WriteString(item.Language)
		w.WriteString(item.DateModified)
		w.WriteStringSlice(item.Words)
	}

	return w.ToMessage(), nil
}

// DeserializeWordsBatch extracts tokenized articles from a binary middleware message.
func DeserializeWordsBatch(message *middleware.Message) (string, int, []TokenizedArticle, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgWordsBatch); err != nil {
		return "", 0, nil, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	count := r.ReadUint32()

	items := make([]TokenizedArticle, count)
	for i := 0; i < int(count); i++ {
		items[i] = TokenizedArticle{
			URL:          r.ReadString(),
			Language:     r.ReadString(),
			DateModified: r.ReadString(),
			Words:        r.ReadStringSlice(),
		}
	}
	if err := r.Err(); err != nil {
		return "", 0, nil, false, 0, err
	}
	return clientID, origin, items, isEOF, expected, nil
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

	for _, pair := range pairs {
		w.WriteString(pair.Word)
		w.WriteStringSlice(pair.Languages)
	}

	return w.ToMessage(), nil
}

// DeserializeSplitWordsBatch extracts split word pairs from a binary middleware message.
func DeserializeSplitWordsBatch(message *middleware.Message) (string, int, []WordLanguagesPair, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgSplitWordsBatch); err != nil {
		return "", 0, nil, false, err
	}

	clientID := r.ReadString()
	partition := int(r.ReadUint32())
	isEOF := r.ReadBool()
	count := r.ReadUint32()

	pairs := make([]WordLanguagesPair, count)
	for i := 0; i < int(count); i++ {
		pairs[i] = WordLanguagesPair{
			Word:      r.ReadString(),
			Languages: r.ReadStringSlice(),
		}
	}
	if err := r.Err(); err != nil {
		return "", 0, nil, false, err
	}
	return clientID, partition, pairs, isEOF, nil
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

	for _, count := range counts {
		w.WriteString(count.Word)
		w.WriteUint32(count.Count)
	}

	return w.ToMessage(), nil
}

// DeserializeSumQ4Batch extracts word count pairs from a binary middleware message.
func DeserializeSumQ4Batch(message *middleware.Message) (string, int, []WordCountPair, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgSumQ4Batch); err != nil {
		return "", 0, nil, false, err
	}

	clientID := r.ReadString()
	partition := int(r.ReadUint32())
	isEOF := r.ReadBool()
	count := r.ReadUint32()

	counts := make([]WordCountPair, count)
	for i := 0; i < int(count); i++ {
		counts[i] = WordCountPair{
			Word:  r.ReadString(),
			Count: r.ReadUint32(),
		}
	}
	if err := r.Err(); err != nil {
		return "", 0, nil, false, err
	}
	return clientID, partition, counts, isEOF, nil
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

	return w.ToMessage(), nil
}

// DeserializeTop20LocalBatch extracts local top 20 items from a binary middleware message.
func DeserializeTop20LocalBatch(message *middleware.Message) (string, int, []model.Q4Result, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgTop20LocalBatch); err != nil {
		return "", 0, nil, false, err
	}

	clientID := r.ReadString()
	partition := int(r.ReadUint32())
	isEOF := r.ReadBool()
	count := r.ReadUint32()

	items := make([]model.Q4Result, count)
	for i := 0; i < int(count); i++ {
		items[i] = model.Q4Result{
			Word:  r.ReadString(),
			Count: r.ReadUint32(),
		}
	}
	if err := r.Err(); err != nil {
		return "", 0, nil, false, err
	}
	return clientID, partition, items, isEOF, nil
}

// Count Words Batch (CountWords -> 2021 queue -> FilterQ5)

// SerializeCountWordsBatch serializes word counts in binary format.
// origin is the CountWords replica that sends it.
// expected is meaningful when isEOF: the number of data batches sent for the client.
func SerializeCountWordsBatch(clientID string, origin int, period string, items []CountWordsPair, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgCountWordsBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteString(period)
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteUint32(uint32(len(items)))

	for _, item := range items {
		w.WriteString(item.URL)
		w.WriteUint32(item.WordCount)
	}

	return w.ToMessage(), nil
}

// DeserializeCountWordsBatch extracts word counts from a binary middleware message.
func DeserializeCountWordsBatch(message *middleware.Message) (string, int, string, []CountWordsPair, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgCountWordsBatch); err != nil {
		return "", 0, "", nil, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	period := r.ReadString()
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	count := r.ReadUint32()

	items := make([]CountWordsPair, count)
	for i := 0; i < int(count); i++ {
		items[i] = CountWordsPair{
			URL:       r.ReadString(),
			WordCount: r.ReadUint32(),
		}
	}
	if err := r.Err(); err != nil {
		return "", 0, "", nil, false, 0, err
	}
	return clientID, origin, period, items, isEOF, expected, nil
}

// Count Words Sum (CountWords -> 2020 queue -> SumQ5)

// SerializeCountWordsSum serializes the sum of words and article count of a batch:
// SumQ5 adds them up, so CountWords combines the batch instead of sending every article
// origin is the CountWords replica that sends it
// expected is meaningful when isEOF: the number of data batches sent for the client
func SerializeCountWordsSum(clientID string, origin int, sum int64, count int64, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgCountWordsSum)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteInt64(sum)
	w.WriteInt64(count)

	return w.ToMessage(), nil
}

// DeserializeCountWordsSum extracts the word sum of a batch from a binary middleware message.
func DeserializeCountWordsSum(message *middleware.Message) (string, int, int64, int64, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgCountWordsSum); err != nil {
		return "", 0, 0, 0, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	sum := r.ReadInt64()
	count := r.ReadInt64()

	if err := r.Err(); err != nil {
		return "", 0, 0, 0, false, 0, err
	}
	return clientID, origin, sum, count, isEOF, expected, nil
}

// Sum Q5 Partial (SumQ5 -> agg queue -> AverageJoiner)

// SerializeSumQ5Partial serializes partial word sum in binary format.
func SerializeSumQ5Partial(clientID string, replicaID int, sum int64, count int64) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgSumQ5Partial)
	w.WriteString(clientID)
	w.WriteUint32(uint32(replicaID))
	w.WriteInt64(sum)
	w.WriteInt64(count)

	return w.ToMessage(), nil
}

// DeserializeSumQ5Partial extracts partial sum from a binary middleware message.
func DeserializeSumQ5Partial(message *middleware.Message) (string, int, int64, int64, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgSumQ5Partial); err != nil {
		return "", 0, 0, 0, err
	}

	clientID := r.ReadString()
	replicaID := int(r.ReadUint32())
	sum := r.ReadInt64()
	count := r.ReadInt64()

	if err := r.Err(); err != nil {
		return "", 0, 0, 0, err
	}
	return clientID, replicaID, sum, count, nil
}

// Average Broadcast (AverageJoiner -> promedio fanout -> FilterQ5)

// SerializeAverageBroadcast serializes computed average in binary format.
func SerializeAverageBroadcast(clientID string, average float64) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgAverageBroadcast)
	w.WriteString(clientID)
	w.WriteFloat64(average)

	return w.ToMessage(), nil
}

// DeserializeAverageBroadcast extracts global average from a binary middleware message.
func DeserializeAverageBroadcast(message *middleware.Message) (string, float64, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgAverageBroadcast); err != nil {
		return "", 0, err
	}

	clientID := r.ReadString()
	average := r.ReadFloat64()

	if err := r.Err(); err != nil {
		return "", 0, err
	}
	return clientID, average, nil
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

	return w.ToMessage(), nil
}

// DeserializeQueryResult extracts a query result from a binary middleware message.
func DeserializeQueryResult(message *middleware.Message) (string, model.QueryID, bool, string, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgQueryResult); err != nil {
		return "", 0, false, "", err
	}

	clientID := r.ReadString()
	queryID := model.QueryID(r.ReadUint32())
	isEnd := r.ReadBool()
	payload := r.ReadString()

	if err := r.Err(); err != nil {
		return "", 0, false, "", err
	}
	return clientID, queryID, isEnd, payload, nil
}

// Stage EOF / Control Synchronization

// SerializeStageEOF serializes EOF coordination message.
// Its a replica's report for a client: received is how many batches the replica
// processed, eofs quant of EOFs received and expected the sum of what the EOFs said.
// The client is done when: all EOFs accounted for and the received add up to the expected (of everything)
func SerializeStageEOF(clientID string, replicaID int, received uint32, eofs uint32, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgStageEOF)
	w.WriteString(clientID)
	w.WriteUint32(uint32(replicaID))
	w.WriteUint32(received)
	w.WriteUint32(eofs)
	w.WriteUint32(expected)

	return w.ToMessage(), nil
}

// DeserializeStageEOF extracts stage EOF information from a binary middleware message.
func DeserializeStageEOF(message *middleware.Message) (string, int, uint32, uint32, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgStageEOF); err != nil {
		return "", 0, 0, 0, 0, err
	}

	clientID := r.ReadString()
	replicaID := int(r.ReadUint32())
	received := r.ReadUint32()
	eofs := r.ReadUint32()
	expected := r.ReadUint32()

	if err := r.Err(); err != nil {
		return "", 0, 0, 0, 0, err
	}
	return clientID, replicaID, received, eofs, expected, nil
}

// Parsed Article (Parser -> parsed_articles topic exchange -> downstream queues)

// SerializeParsedArticle serializes a single parsed article in binary format,
// destined for the topic exchange with a routing key computed from its attributes.
func SerializeParsedArticle(clientID string, article model.Article) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgParsedArticle)
	w.WriteString(clientID)
	w.WriteString(article.URL)
	w.WriteString(article.Name)
	w.WriteString(article.DateModified)
	w.WriteString(article.Language)
	w.WriteString(article.Sections)
	w.WriteString(article.ImageURL)
	w.WriteString(article.Abstract)

	return w.ToMessage(), nil
}

// DeserializeParsedArticle extracts a single parsed article from a binary middleware message.
func DeserializeParsedArticle(message *middleware.Message) (string, model.Article, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgParsedArticle); err != nil {
		return "", model.Article{}, err
	}

	clientID := r.ReadString()
	article := model.Article{
		URL:          r.ReadString(),
		Name:         r.ReadString(),
		DateModified: r.ReadString(),
		Language:     r.ReadString(),
		Sections:     r.ReadString(),
		ImageURL:     r.ReadString(),
		Abstract:     r.ReadString(),
	}
	if err := r.Err(); err != nil {
		return "", model.Article{}, err
	}
	return clientID, article, nil
}

// Parsed Articles Batch (Parser -> parsed_articles topic exchange -> downstream queues)

// SerializeParsedArticlesBatch serializes a group of parsed articles that share
// the same topic routing key, in binary format.
func SerializeParsedArticlesBatch(clientID string, articles []model.Article, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgParsedArticlesBatch)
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

	return w.ToMessage(), nil
}

// DeserializeParsedArticlesBatch extracts a group of parsed articles from a binary middleware message.
func DeserializeParsedArticlesBatch(message *middleware.Message) (string, []model.Article, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgParsedArticlesBatch); err != nil {
		return "", nil, false, err
	}

	clientID := r.ReadString()
	isEOF := r.ReadBool()
	count := r.ReadUint32()

	articles := make([]model.Article, count)
	for i := 0; i < int(count); i++ {
		articles[i] = model.Article{
			URL:          r.ReadString(),
			Name:         r.ReadString(),
			DateModified: r.ReadString(),
			Language:     r.ReadString(),
			Sections:     r.ReadString(),
			ImageURL:     r.ReadString(),
			Abstract:     r.ReadString(),
		}
	}
	if err := r.Err(); err != nil {
		return "", nil, false, err
	}
	return clientID, articles, isEOF, nil
}

// Parsed EOF (Parser -> parsed_articles topic exchange, routing key "eof")

// SerializeParsedEOF serializes a parser replica's closure report for a
// client in binary format. The counters are the batches the replica published
// towards each downstream query class: Q1 (pre-2021 English), Q2 biographies
// and the abstracts consumed by the tokenizer (Q3/Q4/Q5).
func SerializeParsedEOF(clientID string, replicaID int, q1, bio, abstract uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgParsedEOF)
	w.WriteString(clientID)
	w.WriteUint32(uint32(replicaID))
	w.WriteUint32(q1)
	w.WriteUint32(bio)
	w.WriteUint32(abstract)

	return w.ToMessage(), nil
}

// Download Pause (ImagesDownloader replica -> ImagesDownloader control exchange)

// SerializeDownloadPause serializes the notice a replica sends when Wikimedia answers 429:
// no replica downloads until the until time (unix milliseconds).
func SerializeDownloadPause(replicaID int, until int64) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteByte(InnerMsgDownloadPause)
	w.WriteUint32(uint32(replicaID))
	w.WriteInt64(until)

	return w.ToMessage(), nil
}

// DeserializeParsedEOF extracts a parser replica's closure report from a
// binary middleware message.
func DeserializeParsedEOF(message *middleware.Message) (string, int, uint32, uint32, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgParsedEOF); err != nil {
		return "", 0, 0, 0, 0, err
	}

	clientID := r.ReadString()
	replicaID := int(r.ReadUint32())
	q1 := r.ReadUint32()
	bio := r.ReadUint32()
	abstract := r.ReadUint32()

	if err := r.Err(); err != nil {
		return "", 0, 0, 0, 0, err
	}
	return clientID, replicaID, q1, bio, abstract, nil
}

// DeserializeDownloadPause extracts a download pause from a binary middleware message.
func DeserializeDownloadPause(message *middleware.Message) (int, int64, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(InnerMsgDownloadPause); err != nil {
		return 0, 0, err
	}

	replicaID := int(r.ReadUint32())
	until := r.ReadInt64()

	if err := r.Err(); err != nil {
		return 0, 0, err
	}
	return replicaID, until, nil
}
