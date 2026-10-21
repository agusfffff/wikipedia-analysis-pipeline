package external

import (
	"io"

	"tp-wikimedia/common/messageprotocol/external/safeio"
	"tp-wikimedia/common/messageprotocol/external/serializer"
	"tp-wikimedia/common/model"
)

type MsgType uint32

const (
	// Client -> Gateway
	MsgArticleBatch MsgType = iota + 1
	MsgAck
	MsgEndOfRecords

	// Gateway -> Client (Results)
	MsgResultQ1
	MsgResultQ2
	MsgResultQ3
	MsgResultQ4
	MsgResultQ4Top
	MsgResultQ5
	MsgEndOfQuery
	MsgEndOfClient
)

func writeMsgType(writer io.Writer, msgType MsgType) error {
	msg := serializer.SerializeUint32(uint32(msgType))
	return safeio.WriteAll(writer, msg)
}

// ReadMsgType reads the next message type header from the stream.
func ReadMsgType(reader io.Reader) (MsgType, error) {
	buf, err := safeio.ReadAll(reader, serializer.UINT32_SIZE)
	if err != nil {
		return 0, err
	}
	return MsgType(serializer.DeserializeUint32(buf)), nil
}

func readString(reader io.Reader) (string, error) {
	lenBuf, err := safeio.ReadAll(reader, serializer.UINT32_SIZE)
	if err != nil {
		return "", err
	}
	size := serializer.DeserializeUint32(lenBuf)
	if size == 0 {
		return "", nil
	}
	dataBuf, err := safeio.ReadAll(reader, size)
	if err != nil {
		return "", err
	}
	return serializer.DeserializeString(dataBuf), nil
}

func readBytes(reader io.Reader) ([]byte, error) {
	lenBuf, err := safeio.ReadAll(reader, serializer.UINT32_SIZE)
	if err != nil {
		return nil, err
	}
	size := serializer.DeserializeUint32(lenBuf)
	if size == 0 {
		return []byte{}, nil
	}
	dataBuf, err := safeio.ReadAll(reader, size)
	if err != nil {
		return nil, err
	}
	return serializer.DeserializeBytes(dataBuf), nil
}

func readUint32(reader io.Reader) (uint32, error) {
	buf, err := safeio.ReadAll(reader, serializer.UINT32_SIZE)
	if err != nil {
		return 0, err
	}
	return serializer.DeserializeUint32(buf), nil
}

func readInt64(reader io.Reader) (int64, error) {
	buf, err := safeio.ReadAll(reader, serializer.INT64_SIZE)
	if err != nil {
		return 0, err
	}
	return serializer.DeserializeInt64(buf), nil
}

// WriteAck sends an ACK packet.
func WriteAck(writer io.Writer) error {
	return writeMsgType(writer, MsgAck)
}

// WriteEndOfRecords sends an EOF packet signaling end of client records.
func WriteEndOfRecords(writer io.Writer) error {
	return writeMsgType(writer, MsgEndOfRecords)
}

// WriteEndOfQuery signals that a specific query (1..5) has finished sending results.
func WriteEndOfQuery(writer io.Writer, queryID uint32) error {
	msg := serializer.SerializeUint32(uint32(MsgEndOfQuery))
	msg = append(msg, serializer.SerializeUint32(queryID)...)
	return safeio.WriteAll(writer, msg)
}

// ReadEndOfQuery reads the completed QueryID.
func ReadEndOfQuery(reader io.Reader) (uint32, error) {
	return readUint32(reader)
}

// WriteEndOfClient signals that all queries for this client are complete.
func WriteEndOfClient(writer io.Writer) error {
	return writeMsgType(writer, MsgEndOfClient)
}

// serializeRawArticle packs a RawArticle (19 fields from schema.json) into a binary buffer.
func serializeRawArticle(art *model.RawArticle) []byte {
	msg := serializer.SerializeString(art.Abstract)
	msg = append(msg, serializer.SerializeString(art.AdditionalEntities)...)
	msg = append(msg, serializer.SerializeString(art.DateCreated)...)
	msg = append(msg, serializer.SerializeString(art.DateModified)...)
	msg = append(msg, serializer.SerializeString(art.Description)...)
	msg = append(msg, serializer.SerializeString(art.Event)...)
	msg = append(msg, serializer.SerializeInt64(art.Identifier)...)
	msg = append(msg, serializer.SerializeString(art.Image.ContentURL)...)
	msg = append(msg, serializer.SerializeInt64(art.Image.Identifier)...)
	msg = append(msg, serializer.SerializeInt64(art.Image.Width)...)
	msg = append(msg, serializer.SerializeInt64(art.Image.Height)...)
	msg = append(msg, serializer.SerializeString(art.InLanguage.Identifier)...)
	msg = append(msg, serializer.SerializeString(art.Infoboxes)...)
	msg = append(msg, serializer.SerializeString(art.IsPartOf)...)
	msg = append(msg, serializer.SerializeString(art.License)...)
	msg = append(msg, serializer.SerializeString(art.MainEntity)...)
	msg = append(msg, serializer.SerializeString(art.Name)...)
	msg = append(msg, serializer.SerializeString(art.References)...)
	msg = append(msg, serializer.SerializeString(art.Sections)...)
	msg = append(msg, serializer.SerializeString(art.Tables)...)
	msg = append(msg, serializer.SerializeString(art.URL)...)
	msg = append(msg, serializer.SerializeString(art.Version)...)
	return msg
}

func readRawArticle(reader io.Reader) (*model.RawArticle, error) {
	abstract, err := readString(reader)
	if err != nil {
		return nil, err
	}
	addEntities, err := readString(reader)
	if err != nil {
		return nil, err
	}
	dateCreated, err := readString(reader)
	if err != nil {
		return nil, err
	}
	dateModified, err := readString(reader)
	if err != nil {
		return nil, err
	}
	description, err := readString(reader)
	if err != nil {
		return nil, err
	}
	event, err := readString(reader)
	if err != nil {
		return nil, err
	}
	id, err := readInt64(reader)
	if err != nil {
		return nil, err
	}
	imgContentURL, err := readString(reader)
	if err != nil {
		return nil, err
	}
	imgID, err := readInt64(reader)
	if err != nil {
		return nil, err
	}
	imgWidth, err := readInt64(reader)
	if err != nil {
		return nil, err
	}
	imgHeight, err := readInt64(reader)
	if err != nil {
		return nil, err
	}
	langID, err := readString(reader)
	if err != nil {
		return nil, err
	}
	infoboxes, err := readString(reader)
	if err != nil {
		return nil, err
	}
	isPartOf, err := readString(reader)
	if err != nil {
		return nil, err
	}
	license, err := readString(reader)
	if err != nil {
		return nil, err
	}
	mainEntity, err := readString(reader)
	if err != nil {
		return nil, err
	}
	name, err := readString(reader)
	if err != nil {
		return nil, err
	}
	refs, err := readString(reader)
	if err != nil {
		return nil, err
	}
	sections, err := readString(reader)
	if err != nil {
		return nil, err
	}
	tables, err := readString(reader)
	if err != nil {
		return nil, err
	}
	url, err := readString(reader)
	if err != nil {
		return nil, err
	}
	version, err := readString(reader)
	if err != nil {
		return nil, err
	}

	return &model.RawArticle{
		Abstract:           abstract,
		AdditionalEntities: addEntities,
		DateCreated:        dateCreated,
		DateModified:       dateModified,
		Description:        description,
		Event:              event,
		Identifier:         id,
		Image: model.RawImage{
			ContentURL: imgContentURL,
			Identifier: imgID,
			Width:      imgWidth,
			Height:     imgHeight,
		},
		InLanguage: model.RawLanguage{
			Identifier: langID,
		},
		Infoboxes:  infoboxes,
		IsPartOf:   isPartOf,
		License:    license,
		MainEntity: mainEntity,
		Name:       name,
		References: refs,
		Sections:   sections,
		Tables:     tables,
		URL:        url,
		Version:    version,
	}, nil
}

// WriteArticleBatch writes a batch of raw articles: [MsgArticleBatch][count][articles...].
func WriteArticleBatch(writer io.Writer, articles []model.RawArticle) error {
	msg := serializer.SerializeUint32(uint32(MsgArticleBatch))
	msg = append(msg, serializer.SerializeUint32(uint32(len(articles)))...)
	for i := range articles {
		msg = append(msg, serializeRawArticle(&articles[i])...)
	}
	return safeio.WriteAll(writer, msg)
}

// ReadArticleBatch reads a batch of raw articles from the stream.
func ReadArticleBatch(reader io.Reader) ([]model.RawArticle, error) {
	count, err := readUint32(reader)
	if err != nil {
		return nil, err
	}

	articles := make([]model.RawArticle, count)
	for i := 0; i < int(count); i++ {
		art, err := readRawArticle(reader)
		if err != nil {
			return nil, err
		}
		articles[i] = *art
	}
	return articles, nil
}

// WriteResultQ1 writes a Query 1 result: [MsgResultQ1][URL][DateModified].
func WriteResultQ1(writer io.Writer, res *model.Q1Result) error {
	msg := serializer.SerializeUint32(uint32(MsgResultQ1))
	msg = append(msg, serializer.SerializeString(res.URL)...)
	msg = append(msg, serializer.SerializeString(res.DateModified)...)
	return safeio.WriteAll(writer, msg)
}

// ReadResultQ1 reads a Query 1 result from the stream.
func ReadResultQ1(reader io.Reader) (*model.Q1Result, error) {
	url, err := readString(reader)
	if err != nil {
		return nil, err
	}
	date, err := readString(reader)
	if err != nil {
		return nil, err
	}
	return &model.Q1Result{URL: url, DateModified: date}, nil
}

// WriteResultQ2 writes a Query 2 result: [MsgResultQ2][Name][URL][ImageBytes].
func WriteResultQ2(writer io.Writer, res *model.Q2Result) error {
	msg := serializer.SerializeUint32(uint32(MsgResultQ2))
	msg = append(msg, serializer.SerializeString(res.Name)...)
	msg = append(msg, serializer.SerializeString(res.URL)...)
	msg = append(msg, serializer.SerializeBytes(res.ImageBytes)...)
	return safeio.WriteAll(writer, msg)
}

// ReadResultQ2 reads a Query 2 result from the stream.
func ReadResultQ2(reader io.Reader) (*model.Q2Result, error) {
	name, err := readString(reader)
	if err != nil {
		return nil, err
	}
	url, err := readString(reader)
	if err != nil {
		return nil, err
	}
	imgBytes, err := readBytes(reader)
	if err != nil {
		return nil, err
	}
	return &model.Q2Result{Name: name, URL: url, ImageBytes: imgBytes}, nil
}

// WriteResultQ3 writes a Query 3 result: [MsgResultQ3][Word].
func WriteResultQ3(writer io.Writer, res *model.Q3Result) error {
	msg := serializer.SerializeUint32(uint32(MsgResultQ3))
	msg = append(msg, serializer.SerializeString(res.Word)...)
	return safeio.WriteAll(writer, msg)
}

// ReadResultQ3 reads a Query 3 result from the stream.
func ReadResultQ3(reader io.Reader) (*model.Q3Result, error) {
	word, err := readString(reader)
	if err != nil {
		return nil, err
	}
	return &model.Q3Result{Word: word}, nil
}

// WriteResultQ4 writes a single Query 4 pair: [MsgResultQ4][Word][Count].
func WriteResultQ4(writer io.Writer, res *model.Q4Result) error {
	msg := serializer.SerializeUint32(uint32(MsgResultQ4))
	msg = append(msg, serializer.SerializeString(res.Word)...)
	msg = append(msg, serializer.SerializeUint32(res.Count)...)
	return safeio.WriteAll(writer, msg)
}

// ReadResultQ4 reads a single Query 4 pair from the stream.
func ReadResultQ4(reader io.Reader) (*model.Q4Result, error) {
	word, err := readString(reader)
	if err != nil {
		return nil, err
	}
	count, err := readUint32(reader)
	if err != nil {
		return nil, err
	}
	return &model.Q4Result{Word: word, Count: count}, nil
}

// WriteResultQ4Top writes the final Top 20 list: [MsgResultQ4Top][count][(Word, Count)...].
func WriteResultQ4Top(writer io.Writer, items []model.Q4Result) error {
	msg := serializer.SerializeUint32(uint32(MsgResultQ4Top))
	msg = append(msg, serializer.SerializeUint32(uint32(len(items)))...)
	for _, item := range items {
		msg = append(msg, serializer.SerializeString(item.Word)...)
		msg = append(msg, serializer.SerializeUint32(item.Count)...)
	}
	return safeio.WriteAll(writer, msg)
}

// ReadResultQ4Top reads the Top 20 list from the stream.
func ReadResultQ4Top(reader io.Reader) ([]model.Q4Result, error) {
	count, err := readUint32(reader)
	if err != nil {
		return nil, err
	}

	items := make([]model.Q4Result, count)
	for i := 0; i < int(count); i++ {
		word, err := readString(reader)
		if err != nil {
			return nil, err
		}
		c, err := readUint32(reader)
		if err != nil {
			return nil, err
		}
		items[i] = model.Q4Result{Word: word, Count: c}
	}
	return items, nil
}

// WriteResultQ5 writes a Query 5 result: [MsgResultQ5][URL][WordCount].
func WriteResultQ5(writer io.Writer, res *model.Q5Result) error {
	msg := serializer.SerializeUint32(uint32(MsgResultQ5))
	msg = append(msg, serializer.SerializeString(res.URL)...)
	msg = append(msg, serializer.SerializeUint32(res.WordCount)...)
	return safeio.WriteAll(writer, msg)
}

// ReadResultQ5 reads a Query 5 result from the stream.
func ReadResultQ5(reader io.Reader) (*model.Q5Result, error) {
	url, err := readString(reader)
	if err != nil {
		return nil, err
	}
	wordCount, err := readUint32(reader)
	if err != nil {
		return nil, err
	}
	return &model.Q5Result{URL: url, WordCount: wordCount}, nil
}
