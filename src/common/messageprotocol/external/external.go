package external

import (
	"io"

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

	// Client <-> Router (Signaling / Discovery)
	MsgRouterRequestGateway
	MsgRouterResponseGateway

	// Client -> Gateway (Session Setup)
	MsgClientHandshake

	// Router <-> Gateway (Load Balancing Probe)
	MsgRouterStatusProbe
	MsgRouterStatusResponse
	MsgRouterProbeDecision

	// Gateway -> Client (Sequenced Result Batch for SIGKILL deduplication)
	MsgResultBatch
)

func writeMsgType(writer io.Writer, msgType MsgType) error {
	pw := newPacketWriter()
	pw.writeMsgType(msgType)
	return pw.flushTo(writer)
}

// ReadMsgType reads the next message type header from the stream.
func ReadMsgType(reader io.Reader) (MsgType, error) {
	pr := newPacketReader(reader)
	rawType := pr.readUint32()
	if err := pr.err(); err != nil {
		return 0, err
	}
	return MsgType(rawType), nil
}

// WriteAck sends an ACK packet.
func WriteAck(writer io.Writer) error {
	return writeMsgType(writer, MsgAck)
}

// WriteEndOfRecords sends an EOF packet signaling end of client records,
// optionally carrying the authoritative total number of batches streamed by the client.
func WriteEndOfRecords(writer io.Writer, totalBatches ...uint32) error {
	var total uint32
	if len(totalBatches) > 0 {
		total = totalBatches[0]
	}
	pw := newPacketWriter()
	pw.writeMsgType(MsgEndOfRecords)
	pw.writeUint32(total)
	return pw.flushTo(writer)
}

// ReadEndOfRecords reads the total batch count sent with MsgEndOfRecords.
func ReadEndOfRecords(reader io.Reader) (uint32, error) {
	pr := newPacketReader(reader)
	total := pr.readUint32()
	return total, pr.err()
}

// WriteEndOfQuery signals that a specific query (1..5) has finished sending results.
func WriteEndOfQuery(writer io.Writer, queryID uint32) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgEndOfQuery)
	pw.writeUint32(queryID)
	return pw.flushTo(writer)
}

// ReadEndOfQuery reads the completed QueryID.
func ReadEndOfQuery(reader io.Reader) (uint32, error) {
	pr := newPacketReader(reader)
	queryID := pr.readUint32()
	return queryID, pr.err()
}

// WriteEndOfClient signals that all queries for this client are complete.
func WriteEndOfClient(writer io.Writer) error {
	return writeMsgType(writer, MsgEndOfClient)
}

// WriteRouterRequestGateway sends a request from Client to Router for an assigned Gateway,
// optionally carrying the client's estimated dataset volume in bytes.
func WriteRouterRequestGateway(writer io.Writer, clientID string, estimatedBytes ...uint64) error {
	var est uint64
	if len(estimatedBytes) > 0 {
		est = estimatedBytes[0]
	}
	pw := newPacketWriter()
	pw.writeMsgType(MsgRouterRequestGateway)
	pw.writeString(clientID)
	pw.writeInt64(int64(est))
	return pw.flushTo(writer)
}

// ReadRouterRequestGateway reads a client's gateway request from the stream.
func ReadRouterRequestGateway(reader io.Reader) (string, error) {
	clientID, _, err := ReadRouterRequestGatewayWithLoad(reader)
	return clientID, err
}

// ReadRouterRequestGatewayWithLoad reads a client's gateway request along with its estimated dataset bytes.
func ReadRouterRequestGatewayWithLoad(reader io.Reader) (string, uint64, error) {
	pr := newPacketReader(reader)
	clientID := pr.readString()
	est := uint64(pr.readInt64())
	return clientID, est, pr.err()
}

// WriteRouterStatusProbe sends a transactional load probe from Router to Gateway.
func WriteRouterStatusProbe(writer io.Writer) error {
	return writeMsgType(writer, MsgRouterStatusProbe)
}

// WriteRouterStatusResponse sends the Gateway's current remaining work (in bytes) and active session count.
func WriteRouterStatusResponse(writer io.Writer, remainingBytes uint64, activeClients uint32) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgRouterStatusResponse)
	pw.writeInt64(int64(remainingBytes))
	pw.writeUint32(activeClients)
	return pw.flushTo(writer)
}

// ReadRouterStatusResponse reads the Gateway's remaining work (in bytes) and active session count.
func ReadRouterStatusResponse(reader io.Reader) (uint64, uint32, error) {
	pr := newPacketReader(reader)
	remaining := uint64(pr.readInt64())
	active := pr.readUint32()
	return remaining, active, pr.err()
}

// WriteRouterProbeDecision finishes a Router->Gateway probe transaction by either committing
// a client reservation (commit=true) or releasing the lock without reservation (commit=false).
func WriteRouterProbeDecision(writer io.Writer, commit bool, clientID string, estimatedBytes uint64) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgRouterProbeDecision)
	if commit {
		pw.writeUint32(1)
	} else {
		pw.writeUint32(0)
	}
	pw.writeString(clientID)
	pw.writeInt64(int64(estimatedBytes))
	return pw.flushTo(writer)
}

// ReadRouterProbeDecision reads the Router's commit/release decision on an open probe connection.
func ReadRouterProbeDecision(reader io.Reader) (bool, string, uint64, error) {
	pr := newPacketReader(reader)
	commitFlag := pr.readUint32()
	clientID := pr.readString()
	est := uint64(pr.readInt64())
	return commitFlag != 0, clientID, est, pr.err()
}

// WriteRouterResponseGateway sends an assigned Gateway's host, port, and assigned clientID.
func WriteRouterResponseGateway(writer io.Writer, host string, port uint32, clientID string) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgRouterResponseGateway)
	pw.writeString(host)
	pw.writeUint32(port)
	pw.writeString(clientID)
	return pw.flushTo(writer)
}

// ReadRouterResponseGateway reads the assigned Gateway's host, port, and assigned clientID.
func ReadRouterResponseGateway(reader io.Reader) (string, uint32, string, error) {
	pr := newPacketReader(reader)
	host := pr.readString()
	port := pr.readUint32()
	clientID := pr.readString()
	if err := pr.err(); err != nil {
		return "", 0, "", err
	}
	return host, port, clientID, nil
}

// WriteClientHandshake sends the assigned clientID to the Gateway upon connecting.
func WriteClientHandshake(writer io.Writer, clientID string) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgClientHandshake)
	pw.writeString(clientID)
	return pw.flushTo(writer)
}

// ReadClientHandshake reads the clientID sent by the client during initial handshake.
func ReadClientHandshake(reader io.Reader) (string, error) {
	pr := newPacketReader(reader)
	clientID := pr.readString()
	return clientID, pr.err()
}

// serializeRawArticle serializes all 19 raw article fields into the packet writer.
func serializeRawArticle(pw *packetWriter, art *model.RawArticle) {
	pw.writeString(art.Abstract)
	pw.writeString(art.AdditionalEntities)
	pw.writeString(art.DateCreated)
	pw.writeString(art.DateModified)
	pw.writeString(art.Description)
	pw.writeString(art.Event)
	pw.writeInt64(art.Identifier)
	pw.writeString(art.Image.ContentURL)
	pw.writeInt64(art.Image.Identifier)
	pw.writeInt64(art.Image.Width)
	pw.writeInt64(art.Image.Height)
	pw.writeString(art.InLanguage.Identifier)
	pw.writeString(art.Infoboxes)
	pw.writeString(art.IsPartOf)
	pw.writeString(art.License)
	pw.writeString(art.MainEntity)
	pw.writeString(art.Name)
	pw.writeString(art.References)
	pw.writeString(art.Sections)
	pw.writeString(art.Tables)
	pw.writeString(art.URL)
	pw.writeString(art.Version)
}

// readRawArticle deserializes all 19 raw article fields using the sticky-error packet reader.
func readRawArticle(pr *packetReader) model.RawArticle {
	return model.RawArticle{
		Abstract:           pr.readString(),
		AdditionalEntities: pr.readString(),
		DateCreated:        pr.readString(),
		DateModified:       pr.readString(),
		Description:        pr.readString(),
		Event:              pr.readString(),
		Identifier:         pr.readInt64(),
		Image: model.RawImage{
			ContentURL: pr.readString(),
			Identifier: pr.readInt64(),
			Width:      pr.readInt64(),
			Height:     pr.readInt64(),
		},
		InLanguage: model.RawLanguage{
			Identifier: pr.readString(),
		},
		Infoboxes:  pr.readString(),
		IsPartOf:   pr.readString(),
		License:    pr.readString(),
		MainEntity: pr.readString(),
		Name:       pr.readString(),
		References: pr.readString(),
		Sections:   pr.readString(),
		Tables:     pr.readString(),
		URL:        pr.readString(),
		Version:    pr.readString(),
	}
}

// WriteArticleBatch writes a batch of raw articles along with the exact disk bytes
// consumed from the client's dataset files for this batch.
func WriteArticleBatch(writer io.Writer, articles []model.RawArticle, consumedDiskBytes ...uint64) error {
	return WriteArticleBatchWithSeq(writer, 0, articles, consumedDiskBytes...)
}

// WriteArticleBatchWithSeq writes a batch of raw articles along with its deterministic
// 1-based batch sequence number and the disk bytes consumed on the client:
// [MsgArticleBatch][batchSeq][consumedDiskBytes][count][articles...].
func WriteArticleBatchWithSeq(writer io.Writer, batchSeq uint32, articles []model.RawArticle, consumedDiskBytes ...uint64) error {
	var diskBytes uint64
	if len(consumedDiskBytes) > 0 {
		diskBytes = consumedDiskBytes[0]
	}
	pw := newPacketWriter()
	pw.writeMsgType(MsgArticleBatch)
	pw.writeUint32(batchSeq)
	pw.writeInt64(int64(diskBytes))
	pw.writeUint32(uint32(len(articles)))
	for i := range articles {
		serializeRawArticle(pw, &articles[i])
	}
	return pw.flushTo(writer)
}

// ReadArticleBatch reads a batch of raw articles from the stream.
func ReadArticleBatch(reader io.Reader) ([]model.RawArticle, error) {
	articles, _, _, err := ReadArticleBatchWithSeq(reader)
	return articles, err
}

// ReadArticleBatchWithProgress reads a batch of raw articles along with the disk bytes
// consumed by this batch on the client.
func ReadArticleBatchWithProgress(reader io.Reader) ([]model.RawArticle, uint64, error) {
	articles, diskBytes, _, err := ReadArticleBatchWithSeq(reader)
	return articles, diskBytes, err
}

// ReadArticleBatchWithSeq reads a batch of raw articles along with the disk bytes
// consumed and the client's deterministic batch sequence number.
func ReadArticleBatchWithSeq(reader io.Reader) ([]model.RawArticle, uint64, uint32, error) {
	pr := newPacketReader(reader)
	batchSeq := pr.readUint32()
	consumedDiskBytes := uint64(pr.readInt64())
	count := pr.readUint32()
	if err := pr.err(); err != nil {
		return nil, 0, 0, err
	}

	articles := make([]model.RawArticle, count)
	for i := 0; i < int(count); i++ {
		articles[i] = readRawArticle(pr)
	}
	if err := pr.err(); err != nil {
		return nil, 0, 0, err
	}
	return articles, consumedDiskBytes, batchSeq, nil
}

// WriteResultBatch wraps a sequenced query result batch with its protocol identity:
// [MsgResultBatch][queryID][producerID][seqNum][payload].
func WriteResultBatch(writer io.Writer, queryID, producerID, seqNum uint32, payload []byte) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgResultBatch)
	pw.writeUint32(queryID)
	pw.writeUint32(producerID)
	pw.writeUint32(seqNum)
	pw.writeString(string(payload))
	return pw.flushTo(writer)
}

// ReadResultBatch reads a sequenced query result batch from the stream.
func ReadResultBatch(reader io.Reader) (queryID, producerID, seqNum uint32, payload []byte, err error) {
	pr := newPacketReader(reader)
	queryID = pr.readUint32()
	producerID = pr.readUint32()
	seqNum = pr.readUint32()
	raw := pr.readString()
	if err := pr.err(); err != nil {
		return 0, 0, 0, nil, err
	}
	return queryID, producerID, seqNum, []byte(raw), nil
}

// WriteResultQ1 writes a Query 1 result: [MsgResultQ1][URL][DateModified].
func WriteResultQ1(writer io.Writer, res *model.Q1Result) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgResultQ1)
	pw.writeString(res.URL)
	pw.writeString(res.DateModified)
	return pw.flushTo(writer)
}

// ReadResultQ1 reads a Query 1 result from the stream.
func ReadResultQ1(reader io.Reader) (*model.Q1Result, error) {
	pr := newPacketReader(reader)
	res := &model.Q1Result{
		URL:          pr.readString(),
		DateModified: pr.readString(),
	}
	if err := pr.err(); err != nil {
		return nil, err
	}
	return res, nil
}

// WriteResultQ2 writes a Query 2 result: [MsgResultQ2][Name][URL][ImageBytes].
func WriteResultQ2(writer io.Writer, res *model.Q2Result) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgResultQ2)
	pw.writeString(res.Name)
	pw.writeString(res.URL)
	pw.writeBytes(res.ImageBytes)
	return pw.flushTo(writer)
}

// ReadResultQ2 reads a Query 2 result from the stream.
func ReadResultQ2(reader io.Reader) (*model.Q2Result, error) {
	pr := newPacketReader(reader)
	res := &model.Q2Result{
		Name:       pr.readString(),
		URL:        pr.readString(),
		ImageBytes: pr.readBytes(),
	}
	if err := pr.err(); err != nil {
		return nil, err
	}
	return res, nil
}

// WriteResultQ3 writes a Query 3 result: [MsgResultQ3][Word].
func WriteResultQ3(writer io.Writer, res *model.Q3Result) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgResultQ3)
	pw.writeString(res.Word)
	return pw.flushTo(writer)
}

// ReadResultQ3 reads a Query 3 result from the stream.
func ReadResultQ3(reader io.Reader) (*model.Q3Result, error) {
	pr := newPacketReader(reader)
	word := pr.readString()
	if err := pr.err(); err != nil {
		return nil, err
	}
	return &model.Q3Result{Word: word}, nil
}

// WriteResultQ4 writes a single Query 4 pair: [MsgResultQ4][Word][Count].
func WriteResultQ4(writer io.Writer, res *model.Q4Result) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgResultQ4)
	pw.writeString(res.Word)
	pw.writeUint32(res.Count)
	return pw.flushTo(writer)
}

// ReadResultQ4 reads a single Query 4 pair from the stream.
func ReadResultQ4(reader io.Reader) (*model.Q4Result, error) {
	pr := newPacketReader(reader)
	res := &model.Q4Result{
		Word:  pr.readString(),
		Count: pr.readUint32(),
	}
	if err := pr.err(); err != nil {
		return nil, err
	}
	return res, nil
}

// WriteResultQ4Top writes the final Top 20 list: [MsgResultQ4Top][count][(Word, Count)...].
func WriteResultQ4Top(writer io.Writer, items []model.Q4Result) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgResultQ4Top)
	pw.writeUint32(uint32(len(items)))
	for _, item := range items {
		pw.writeString(item.Word)
		pw.writeUint32(item.Count)
	}
	return pw.flushTo(writer)
}

// ReadResultQ4Top reads the Top 20 list from the stream.
func ReadResultQ4Top(reader io.Reader) ([]model.Q4Result, error) {
	pr := newPacketReader(reader)
	count := pr.readUint32()
	if err := pr.err(); err != nil {
		return nil, err
	}

	items := make([]model.Q4Result, count)
	for i := 0; i < int(count); i++ {
		items[i] = model.Q4Result{
			Word:  pr.readString(),
			Count: pr.readUint32(),
		}
	}
	if err := pr.err(); err != nil {
		return nil, err
	}
	return items, nil
}

// WriteResultQ5 writes a Query 5 result: [MsgResultQ5][URL][WordCount].
func WriteResultQ5(writer io.Writer, res *model.Q5Result) error {
	pw := newPacketWriter()
	pw.writeMsgType(MsgResultQ5)
	pw.writeString(res.URL)
	pw.writeUint32(res.WordCount)
	return pw.flushTo(writer)
}

// ReadResultQ5 reads a Query 5 result from the stream.
func ReadResultQ5(reader io.Reader) (*model.Q5Result, error) {
	pr := newPacketReader(reader)
	res := &model.Q5Result{
		URL:       pr.readString(),
		WordCount: pr.readUint32(),
	}
	if err := pr.err(); err != nil {
		return nil, err
	}
	return res, nil
}
