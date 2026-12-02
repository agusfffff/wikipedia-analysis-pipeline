package inner

import (
	"errors"

	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
)

// ErrMalformed marks a message that cannot be read as a message of this
// protocol (cut short, wrong type byte). reading it again gives the same
// error, so the consumer drops it instead of requeueing it
var ErrMalformed = errors.New("inner: malformed message")

// Message type identifiers for inner binary protocol.
const (
	MsgArticlesBatch       byte = 0x01
	MsgAbstractItem        byte = 0x04
	MsgWordsBatch          byte = 0x05
	MsgSplitWordsBatch     byte = 0x06
	MsgSumQ4Batch          byte = 0x07
	MsgTop20LocalBatch     byte = 0x08
	MsgCountWordsBatch     byte = 0x09
	MsgSumQ5Partial        byte = 0x0A
	MsgAverageBroadcast    byte = 0x0B
	MsgQueryResult         byte = 0x0C
	MsgStageEOF            byte = 0x0D
	MsgWordItem            byte = 0x0E
	MsgParsedArticle       byte = 0x0F
	MsgParsedArticlesBatch byte = 0x10
	MsgParsedEOF           byte = 0x11
	MsgCountWordsSum       byte = 0x12
	MsgDownloadPause       byte = 0x13
	MsgClientAbort         byte = 0x14
	MsgDownloadFallback    byte = 0x15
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

// SerializeArticlesBatch serializes a batch of articles in binary format,
// optionally carrying the client's deterministic batch sequence number.
func SerializeArticlesBatch(clientID string, articles []model.Article, isEOF bool, seqNum ...uint32) (*middleware.Message, error) {
	var seq uint32
	if len(seqNum) > 0 {
		seq = seqNum[0]
	}
	return serializeArticlesBatch(clientID, articles, isEOF, 0, "", seq)
}

// SerializeArticlesEOF serializes the end of a client's article stream in
// binary format. sourceID identifies the gateway that handled the client and
// expected is the total amount of batches it published for the client.
func SerializeArticlesEOF(clientID, sourceID string, expected uint32) (*middleware.Message, error) {
	return serializeArticlesBatch(clientID, nil, true, expected, sourceID, 0)
}

func serializeArticlesBatch(clientID string, articles []model.Article, isEOF bool, expected uint32, sourceID string, seqNum uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgArticlesBatch)
	w.WriteString(clientID)
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteString(sourceID)
	w.WriteUint32(seqNum)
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
	clientID, articles, isEOF, expected, sourceID, _, err := DeserializeArticlesBatchWithSeq(message)
	return clientID, articles, isEOF, expected, sourceID, err
}

// DeserializeArticlesBatchWithSeq extracts articles, stream metadata, and the
// deterministic batch sequence number from a binary middleware message.
func DeserializeArticlesBatchWithSeq(message *middleware.Message) (string, []model.Article, bool, uint32, string, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgArticlesBatch); err != nil {
		return "", nil, false, 0, "", 0, err
	}

	clientID := r.ReadString()
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	sourceID := r.ReadString()
	seqNum := r.ReadUint32()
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
		return "", nil, false, 0, "", 0, err
	}
	return clientID, articles, isEOF, expected, sourceID, seqNum, nil
}

// Abstract Item (Parser -> Abstract queue -> Tokenizer)

// SerializeAbstractItem serializes a single article abstract in binary format.
func SerializeAbstractItem(clientID string, item AbstractItem) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgAbstractItem)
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
	w.WriteUint8(MsgAbstractItem)
	w.WriteString(clientID)
	w.WriteBool(true)
	w.WriteUint32(totalArticles)

	return w.ToMessage(), nil
}

// DeserializeAbstractItem extracts a single abstract item from a binary middleware message.
func DeserializeAbstractItem(message *middleware.Message) (string, AbstractItem, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgAbstractItem); err != nil {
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
	w.WriteUint8(MsgWordItem)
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
	if err := r.ExpectByte(MsgWordItem); err != nil {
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
// origin is the producer replica that sends it.
// expected is only meaningful when isEOF: the number of data batches sent for the client.
func SerializeWordsBatch(clientID string, origin int, items []TokenizedArticle, isEOF bool, expected uint32) (*middleware.Message, error) {
	return SerializeWordsBatchWithSeq(clientID, origin, 0, items, isEOF, expected)
}

// SerializeWordsBatchWithSeq serializes tokenized articles along with a deterministic
// batch sequence number for downstream idempotent deduplication.
func SerializeWordsBatchWithSeq(clientID string, origin int, seqNum uint32, items []TokenizedArticle, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgWordsBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteUint32(seqNum)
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
	clientID, origin, _, items, isEOF, expected, err := DeserializeWordsBatchWithSeq(message)
	return clientID, origin, items, isEOF, expected, err
}

// DeserializeWordsBatchWithSeq extracts tokenized articles and the batch sequence number.
func DeserializeWordsBatchWithSeq(message *middleware.Message) (string, int, uint32, []TokenizedArticle, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgWordsBatch); err != nil {
		return "", 0, 0, nil, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	seqNum := r.ReadUint32()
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
		return "", 0, 0, nil, false, 0, err
	}
	return clientID, origin, seqNum, items, isEOF, expected, nil
}

// Split Words Batch (SplitWords -> split_words exchange -> WordsShared)

// SerializeSplitWordsBatch serializes partitioned words in binary format.
// expected is only meaningful when isEOF: the number of data batches this replica sent to the partition.
func SerializeSplitWordsBatch(clientID string, origin int, pairs []WordLanguagesPair, isEOF bool, expected uint32) (*middleware.Message, error) {
	return SerializeSplitWordsBatchWithSeq(clientID, origin, 0, pairs, isEOF, expected)
}

// SerializeSplitWordsBatchWithSeq serializes partitioned words along with a deterministic
// batch sequence number for downstream deduplication.
func SerializeSplitWordsBatchWithSeq(clientID string, origin int, seqNum uint32, pairs []WordLanguagesPair, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgSplitWordsBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteUint32(seqNum)
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteUint32(uint32(len(pairs)))

	for _, pair := range pairs {
		w.WriteString(pair.Word)
		w.WriteStringSlice(pair.Languages)
	}

	return w.ToMessage(), nil
}

// DeserializeSplitWordsBatch extracts split word pairs from a binary middleware message.
func DeserializeSplitWordsBatch(message *middleware.Message) (string, int, []WordLanguagesPair, bool, uint32, error) {
	clientID, origin, _, pairs, isEOF, expected, err := DeserializeSplitWordsBatchWithSeq(message)
	return clientID, origin, pairs, isEOF, expected, err
}

// DeserializeSplitWordsBatchWithSeq extracts split word pairs and the batch sequence number.
func DeserializeSplitWordsBatchWithSeq(message *middleware.Message) (string, int, uint32, []WordLanguagesPair, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgSplitWordsBatch); err != nil {
		return "", 0, 0, nil, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	seqNum := r.ReadUint32()
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	count := r.ReadUint32()

	pairs := make([]WordLanguagesPair, count)
	for i := 0; i < int(count); i++ {
		pairs[i] = WordLanguagesPair{
			Word:      r.ReadString(),
			Languages: r.ReadStringSlice(),
		}
	}
	if err := r.Err(); err != nil {
		return "", 0, 0, nil, false, 0, err
	}
	return clientID, origin, seqNum, pairs, isEOF, expected, nil
}

// Sum Q4 Batch (SumQ4 -> sum_partials exchange -> Top20Reducer)

// SerializeSumQ4Batch serializes partitioned word counts in binary format.
// The EOF carries in expected the batches this replica sent to the partition.
func SerializeSumQ4Batch(clientID string, origin int, counts []WordCountPair, isEOF bool, expected uint32) (*middleware.Message, error) {
	return SerializeSumQ4BatchWithSeq(clientID, origin, 0, counts, isEOF, expected)
}

// SerializeSumQ4BatchWithSeq serializes partitioned word counts along with a deterministic
// batch sequence number for downstream deduplication.
func SerializeSumQ4BatchWithSeq(clientID string, origin int, seqNum uint32, counts []WordCountPair, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgSumQ4Batch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteUint32(seqNum)
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteUint32(uint32(len(counts)))

	for _, count := range counts {
		w.WriteString(count.Word)
		w.WriteUint32(count.Count)
	}

	return w.ToMessage(), nil
}

// DeserializeSumQ4Batch extracts word count pairs from a binary middleware message.
func DeserializeSumQ4Batch(message *middleware.Message) (string, int, []WordCountPair, bool, uint32, error) {
	clientID, origin, _, counts, isEOF, expected, err := DeserializeSumQ4BatchWithSeq(message)
	return clientID, origin, counts, isEOF, expected, err
}

// DeserializeSumQ4BatchWithSeq extracts word count pairs and the batch sequence number.
func DeserializeSumQ4BatchWithSeq(message *middleware.Message) (string, int, uint32, []WordCountPair, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgSumQ4Batch); err != nil {
		return "", 0, 0, nil, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	seqNum := r.ReadUint32()
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	count := r.ReadUint32()

	counts := make([]WordCountPair, count)
	for i := 0; i < int(count); i++ {
		counts[i] = WordCountPair{
			Word:  r.ReadString(),
			Count: r.ReadUint32(),
		}
	}
	if err := r.Err(); err != nil {
		return "", 0, 0, nil, false, 0, err
	}
	return clientID, origin, seqNum, counts, isEOF, expected, nil
}

// Top 20 Local Batch (Top20Reducer -> top20_parcial queue -> Top20Joiner)

// SerializeTop20LocalBatch serializes the local top 20 in binary format.
func SerializeTop20LocalBatch(clientID string, partition int, items []model.Q4Result, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgTop20LocalBatch)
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
	if err := r.ExpectByte(MsgTop20LocalBatch); err != nil {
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
// origin is the CountWords/FilterQ5 replica that sends it.
// expected is meaningful when isEOF: the number of data batches sent for the client.
func SerializeCountWordsBatch(clientID string, origin int, period string, items []CountWordsPair, isEOF bool, expected uint32) (*middleware.Message, error) {
	return SerializeCountWordsBatchWithSeq(clientID, origin, 0, period, items, isEOF, expected)
}

// SerializeCountWordsBatchWithSeq serializes word counts along with a deterministic
// batch sequence number for downstream deduplication.
func SerializeCountWordsBatchWithSeq(clientID string, origin int, seqNum uint32, period string, items []CountWordsPair, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgCountWordsBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteUint32(seqNum)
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
	clientID, origin, _, period, items, isEOF, expected, err := DeserializeCountWordsBatchWithSeq(message)
	return clientID, origin, period, items, isEOF, expected, err
}

// DeserializeCountWordsBatchWithSeq extracts word counts and the batch sequence number.
func DeserializeCountWordsBatchWithSeq(message *middleware.Message) (string, int, uint32, string, []CountWordsPair, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgCountWordsBatch); err != nil {
		return "", 0, 0, "", nil, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	seqNum := r.ReadUint32()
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
		return "", 0, 0, "", nil, false, 0, err
	}
	return clientID, origin, seqNum, period, items, isEOF, expected, nil
}

// Count Words Sum (CountWords -> 2020 queue -> SumQ5)

// SerializeCountWordsSum serializes the sum of words and article count of a batch:
// SumQ5 adds them up, so CountWords combines the batch instead of sending every article
// origin is the CountWords replica that sends it
// expected is meaningful when isEOF: the number of data batches sent for the client
func SerializeCountWordsSum(clientID string, origin int, sum int64, count int64, isEOF bool, expected uint32) (*middleware.Message, error) {
	return SerializeCountWordsSumWithSeq(clientID, origin, 0, sum, count, isEOF, expected)
}

// SerializeCountWordsSumWithSeq serializes the word sum along with a deterministic
// batch sequence number for downstream deduplication.
func SerializeCountWordsSumWithSeq(clientID string, origin int, seqNum uint32, sum int64, count int64, isEOF bool, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgCountWordsSum)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteUint32(seqNum)
	w.WriteBool(isEOF)
	w.WriteUint32(expected)
	w.WriteInt64(sum)
	w.WriteInt64(count)

	return w.ToMessage(), nil
}

// DeserializeCountWordsSum extracts the word sum of a batch from a binary middleware message.
func DeserializeCountWordsSum(message *middleware.Message) (string, int, int64, int64, bool, uint32, error) {
	clientID, origin, _, sum, count, isEOF, expected, err := DeserializeCountWordsSumWithSeq(message)
	return clientID, origin, sum, count, isEOF, expected, err
}

// DeserializeCountWordsSumWithSeq extracts the word sum and the batch sequence number.
func DeserializeCountWordsSumWithSeq(message *middleware.Message) (string, int, uint32, int64, int64, bool, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgCountWordsSum); err != nil {
		return "", 0, 0, 0, 0, false, 0, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	seqNum := r.ReadUint32()
	isEOF := r.ReadBool()
	expected := r.ReadUint32()
	sum := r.ReadInt64()
	count := r.ReadInt64()

	if err := r.Err(); err != nil {
		return "", 0, 0, 0, 0, false, 0, err
	}
	return clientID, origin, seqNum, sum, count, isEOF, expected, nil
}

// Sum Q5 Partial (SumQ5 -> agg queue -> AverageJoiner)

// SerializeSumQ5Partial serializes partial word sum in binary format.
func SerializeSumQ5Partial(clientID string, replicaID int, sum int64, count int64) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgSumQ5Partial)
	w.WriteString(clientID)
	w.WriteUint32(uint32(replicaID))
	w.WriteInt64(sum)
	w.WriteInt64(count)

	return w.ToMessage(), nil
}

// DeserializeSumQ5Partial extracts partial sum from a binary middleware message.
func DeserializeSumQ5Partial(message *middleware.Message) (string, int, int64, int64, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgSumQ5Partial); err != nil {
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
	w.WriteUint8(MsgAverageBroadcast)
	w.WriteString(clientID)
	w.WriteFloat64(average)

	return w.ToMessage(), nil
}

// DeserializeAverageBroadcast extracts global average from a binary middleware message.
func DeserializeAverageBroadcast(message *middleware.Message) (string, float64, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgAverageBroadcast); err != nil {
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
	return SerializeQueryResultWithSeq(clientID, queryID, 0, 0, isEnd, payload)
}

// SerializeQueryResultWithSeq serializes query result along with the producer
// replica ID and batch sequence number for downstream deduplication.
func SerializeQueryResultWithSeq(clientID string, queryID model.QueryID, producerID int, seqNum uint32, isEnd bool, payload string) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgQueryResult)
	w.WriteString(clientID)
	w.WriteUint32(uint32(queryID))
	w.WriteBool(isEnd)
	w.WriteString(payload)
	w.WriteUint32(uint32(producerID))
	w.WriteUint32(seqNum)

	return w.ToMessage(), nil
}

// DeserializeQueryResult extracts a query result from a binary middleware message.
func DeserializeQueryResult(message *middleware.Message) (string, model.QueryID, bool, string, error) {
	clientID, queryID, _, _, isEnd, payload, err := DeserializeQueryResultWithSeq(message)
	return clientID, queryID, isEnd, payload, err
}

// DeserializeQueryResultWithSeq extracts a query result along with producerID and seqNum.
func DeserializeQueryResultWithSeq(message *middleware.Message) (string, model.QueryID, int, uint32, bool, string, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgQueryResult); err != nil {
		return "", 0, 0, 0, false, "", err
	}

	clientID := r.ReadString()
	queryID := model.QueryID(r.ReadUint32())
	isEnd := r.ReadBool()
	payload := r.ReadString()
	producerID := int(r.ReadUint32())
	seqNum := r.ReadUint32()

	if err := r.Err(); err != nil {
		return "", 0, 0, 0, false, "", err
	}
	return clientID, queryID, producerID, seqNum, isEnd, payload, nil
}

// SerializeQueryEnd serializes the end of a query sent by one replica: the
// gateway closes the query once it got the end of every one of the total
// replicas. It is a query result with isEnd set plus replicaID and total, so
// DeserializeQueryResult still reads it as an end marker.
func SerializeQueryEnd(clientID string, queryID model.QueryID, replicaID, total int) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgQueryResult)
	w.WriteString(clientID)
	w.WriteUint32(uint32(queryID))
	w.WriteBool(true)
	w.WriteString("")
	w.WriteUint32(uint32(replicaID))
	w.WriteUint32(uint32(total))

	return w.ToMessage(), nil
}

// DeserializeQueryEnd extracts the replica and total replicas of a query end.
func DeserializeQueryEnd(message *middleware.Message) (replicaID, total int, err error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgQueryResult); err != nil {
		return 0, 0, err
	}

	r.ReadString()
	r.ReadUint32()
	r.ReadBool()
	r.ReadString()
	replicaID = int(r.ReadUint32())
	total = int(r.ReadUint32())

	if err := r.Err(); err != nil {
		return 0, 0, err
	}
	return replicaID, total, nil
}

// Stage EOF / Control Synchronization

// SerializeStageEOF serializes EOF coordination message.
// Its a replica's report for a client: received is how many batches the replica
// processed, eofs quant of EOFs received and expected the sum of what the EOFs said.
// The client is done when: all EOFs accounted for and the received add up to the expected (of everything)
func SerializeStageEOF(clientID string, replicaID int, received uint32, eofs uint32, expected uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgStageEOF)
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
	if err := r.ExpectByte(MsgStageEOF); err != nil {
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
	w.WriteUint8(MsgParsedArticle)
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
	if err := r.ExpectByte(MsgParsedArticle); err != nil {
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
	return SerializeParsedArticlesBatchWithSeq(clientID, 0, 0, articles, isEOF)
}

// SerializeParsedArticlesBatchWithSeq serializes a group of parsed articles along
// with the producer origin ID and deterministic batch sequence number.
func SerializeParsedArticlesBatchWithSeq(clientID string, origin int, seqNum uint32, articles []model.Article, isEOF bool) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgParsedArticlesBatch)
	w.WriteString(clientID)
	w.WriteUint32(uint32(origin))
	w.WriteUint32(seqNum)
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
	clientID, _, _, articles, isEOF, err := DeserializeParsedArticlesBatchWithSeq(message)
	return clientID, articles, isEOF, err
}

// DeserializeParsedArticlesBatchWithSeq extracts parsed articles along with origin and seqNum.
func DeserializeParsedArticlesBatchWithSeq(message *middleware.Message) (string, int, uint32, []model.Article, bool, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgParsedArticlesBatch); err != nil {
		return "", 0, 0, nil, false, err
	}

	clientID := r.ReadString()
	origin := int(r.ReadUint32())
	seqNum := r.ReadUint32()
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
		return "", 0, 0, nil, false, err
	}
	return clientID, origin, seqNum, articles, isEOF, nil
}

// Parsed EOF (Parser -> parsed_articles topic exchange, routing key "eof")

// SerializeParsedEOF serializes a parser replica's closure report for a
// client in binary format. The counters are the batches the replica published
// towards each downstream query class: Q1 (pre-2021 English), Q2 biographies
// and the abstracts consumed by the tokenizer (Q3/Q4/Q5).
func SerializeParsedEOF(clientID string, replicaID int, q1, bio, abstract uint32) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgParsedEOF)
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
	w.WriteUint8(MsgDownloadPause)
	w.WriteUint32(uint32(replicaID))
	w.WriteInt64(until)

	return w.ToMessage(), nil
}

// DeserializeParsedEOF extracts a parser replica's closure report from a
// binary middleware message.
func DeserializeParsedEOF(message *middleware.Message) (string, int, uint32, uint32, uint32, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgParsedEOF); err != nil {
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
	if err := r.ExpectByte(MsgDownloadPause); err != nil {
		return 0, 0, err
	}

	replicaID := int(r.ReadUint32())
	until := r.ReadInt64()

	if err := r.Err(); err != nil {
		return 0, 0, err
	}
	return replicaID, until, nil
}

// Download Fallback (ImagesDownloader replica -> ImagesDownloader control exchange)

// SerializeDownloadFallback notifies sibling images_downloader replicas to switch
// to the mock image fallback until the given unix-millisecond timestamp.
func SerializeDownloadFallback(replicaID int, until int64) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgDownloadFallback)
	w.WriteUint32(uint32(replicaID))
	w.WriteInt64(until)

	return w.ToMessage(), nil
}

// DeserializeDownloadFallback extracts a download fallback window from a binary middleware message.
func DeserializeDownloadFallback(message *middleware.Message) (int, int64, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgDownloadFallback); err != nil {
		return 0, 0, err
	}

	replicaID := int(r.ReadUint32())
	until := r.ReadInt64()

	if err := r.Err(); err != nil {
		return 0, 0, err
	}
	return replicaID, until, nil
}

// Client Abort (Gateway -> pipeline stages)

// SerializeClientAbort serializes a cancellation signal for clientID so every
// downstream stage drops its in-memory state, disk files, and dynamic queues.
func SerializeClientAbort(clientID string) (*middleware.Message, error) {
	w := newBinaryWriter()
	w.WriteUint8(MsgClientAbort)
	w.WriteString(clientID)
	return w.ToMessage(), nil
}

// DeserializeClientAbort extracts the aborted clientID from a MsgClientAbort message.
func DeserializeClientAbort(message *middleware.Message) (string, error) {
	r := newBinaryReader([]byte(message.Body))
	if err := r.ExpectByte(MsgClientAbort); err != nil {
		return "", err
	}
	clientID := r.ReadString()
	if err := r.Err(); err != nil {
		return "", err
	}
	return clientID, nil
}
