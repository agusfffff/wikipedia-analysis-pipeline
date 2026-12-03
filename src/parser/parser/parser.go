package parser

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"

	"tp-wikimedia/common/batchlog"
	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shard"
	"tp-wikimedia/common/shutdown"
)

// the gateway sends one EOF per client and parser replica, with a fixed origin
const gatewayUpstreams = 1

var bioSectionNames = map[string]bool{
	"biography":  true,
	"biographie": true,
}

// articleClass identifies one of the downstream query queues:
// - Q1 (pre-2021 English articles),
// - Q2 (pre-2021 biographies)
// - and the abstracts consumed by the tokenizer (Q3/Q4/Q5).
type articleClass int

const (
	classQ1 articleClass = iota
	classBio
	classAbstract
	ClassCount
)

func (c articleClass) String() string {
	switch c {
	case classQ1:
		return "q1"
	case classBio:
		return "bio"
	case classAbstract:
		return "abstract"
	}
	return "unknown"
}

// sentCounts per destination
// data of ParsedEOF: Q1 and Bio per replica of results_q1 and results_q2,
// Abstract in total (Q3/Q4 partitions) and per replica of sum_q5 and filter_q5
type sentCounts struct {
	Q1       []uint32
	Bio      []uint32
	Abstract uint32
	SumQ5    []uint32
	FilterQ5 []uint32
}

// inputs of the final nodes
// the parser sends them its ParsedEOF directly
type Finals struct {
	ResultsQ2     middleware.Middleware
	WordsSharedQ3 Partitions
	Top20Q4       Partitions
	SumQ5         Replicas
	FilterQ5      Replicas
}

// a final node split in replicas, each one gets the abstract batches k with
// shard.Replica(k, Quantity) == its id (count_words routes them that way,
// with or without data)
type Replicas struct {
	EOFExchange middleware.Middleware
	Quantity    int
}

// a final node split in partitions, each one gets every abstract batch
type Partitions struct {
	EOFExchange middleware.Middleware
	Keys        []string // routing key of each partition, the same its router uses
}

// Parser: it gets batches k of articles of the gateway and saves each one in batchlog.
// it publishes the articles of each query: the Q1 ones (en, up to 2020) to results_q1, the bios
// (up to 2020) to images_downloader and the abstracts (en/fr) to the tokenizer.
// once the gateway sent its EOF and all of the batches arrived, it sends its
// ParsedEOF to every final node, with how many batches each one got.
// the counts are rebuilt from the log after a restart.
type Parser struct {
	queues            [ClassCount]middleware.Middleware
	finals            Finals
	log               *batchlog.Log
	replicaID         int
	resultsQ1Quantity int
	resultsQ2Quantity int
	counts            map[string]*sentCounts
}

func New(queues [ClassCount]middleware.Middleware, finals Finals, dir string, replicaID, parserQuantity, resultsQ1Quantity, resultsQ2Quantity int) (*Parser, error) {
	if resultsQ1Quantity <= 0 {
		resultsQ1Quantity = 1
	}
	if resultsQ2Quantity <= 0 {
		resultsQ2Quantity = 1
	}
	if finals.SumQ5.Quantity <= 0 {
		finals.SumQ5.Quantity = 1
	}
	if finals.FilterQ5.Quantity <= 0 {
		finals.FilterQ5.Quantity = 1
	}
	p := &Parser{
		queues:            queues,
		finals:            finals,
		replicaID:         replicaID,
		resultsQ1Quantity: resultsQ1Quantity,
		resultsQ2Quantity: resultsQ2Quantity,
		counts:            make(map[string]*sentCounts),
	}

	log, err := batchlog.Open(dir, gatewayUpstreams, parserQuantity, p.replay)

	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}

	p.log = log
	return p, nil
}

func (p *Parser) Run(input middleware.Middleware) error {
	defer func() {
		if err := p.log.Close(); err != nil {
			slog.Error("while closing batchlog", "err", err)
		}
	}()
	shutdown.StopConsumingOnSignal(input)
	return input.StartConsuming(p.handleMessage)
}

func (p *Parser) handleMessage(msg middleware.Message, ack func(), nack func()) {
	err := p.process(msg)
	switch {
	case err == nil:
		ack()
	case errors.Is(err, inner.ErrMalformed):
		slog.Error("malformed message, dropping", "err", err)
		ack()
	default:
		slog.Error("processing message, will be requeued", "err", err)
		nack()
	}
}

// publish first and save after: so redelivery publishes again if something fails
func (p *Parser) process(msg middleware.Message) error {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientID, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("%w: deserializing ClientAbort: %w", inner.ErrMalformed, err)
		}

		return p.abortClient(clientID)
	}

	clientID, articles, isEOF, expected, sourceID, k, err := inner.DeserializeArticlesBatchWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing articles batch: %w", inner.ErrMalformed, err)
	}

	var res batchlog.Result

	if isEOF {
		slog.Info("upstream EOF received", "client", clientID, "source", sourceID, "expected", expected)

		res, err = p.log.SentCount(clientID, sourceID, expected)
		if err != nil {
			return fmt.Errorf("saving EOF of client %s: %w", clientID, err)
		}
	} else {
		groups := groupByClass(articles)

		if err := p.publishGroups(clientID, k, groups); err != nil {
			return err
		}

		mask := maskOf(groups)

		res, err = p.log.Batch(clientID, k, encodeEffect(k, mask))
		if err != nil {
			return fmt.Errorf("saving batch %d of client %s: %w", k, clientID, err)
		}
		if !res.Duplicate {
			p.count(clientID, k, mask)
		}
	}
	return p.closeIfComplete(clientID, res)
}

// the effect of batch k: k and a bit per class that had data
func encodeEffect(k uint32, mask byte) []byte {
	w := binio.NewWriter()
	w.WriteUint32(k)
	w.WriteUint8(mask)
	return w.Bytes()
}

// one bit per class that has articles: bit 0 Q1, bit 1 Bio, bit 2 Abstract
func maskOf(groups [ClassCount][]model.Article) byte {
	var mask byte
	for class := range ClassCount {
		if len(groups[class]) > 0 {
			mask |= 1 << class
		}
	}
	return mask
}

// rebuilds the counts from the log when the node starts
func (p *Parser) replay(clientID string, effect []byte) {
	r := binio.NewReader(effect)
	k := r.ReadUint32()
	mask := r.ReadUint8()
	if err := r.Err(); err != nil {
		slog.Error("corrupt parser effect, skipping", "client", clientID, "err", err)
		return
	}
	p.count(clientID, k, mask)
}

// adds batch k to the counts of every destination that got data
func (p *Parser) count(clientID string, k uint32, mask byte) {
	m := p.sentCountsOf(clientID)
	if mask&(1<<classQ1) != 0 {
		m.Q1[shard.Replica(k, p.resultsQ1Quantity)-1]++
	}
	if mask&(1<<classBio) != 0 {
		m.Bio[shard.Replica(k, p.resultsQ2Quantity)-1]++
	}
	if mask&(1<<classAbstract) != 0 {
		m.Abstract++
		m.SumQ5[shard.Replica(k, p.finals.SumQ5.Quantity)-1]++
		m.FilterQ5[shard.Replica(k, p.finals.FilterQ5.Quantity)-1]++
	}
}

func (p *Parser) sentCountsOf(clientID string) *sentCounts {
	m, ok := p.counts[clientID]
	if !ok {
		m = &sentCounts{Q1: make([]uint32, p.resultsQ1Quantity), Bio: make([]uint32, p.resultsQ2Quantity), SumQ5: make([]uint32, p.finals.SumQ5.Quantity), FilterQ5: make([]uint32, p.finals.FilterQ5.Quantity)}
		p.counts[clientID] = m
	}
	return m
}

// publishes every class that has data, in parallel: each send waits for its
// confirm, so this way the batch waits for the slowest one, not for the sum
func (p *Parser) publishGroups(clientID string, k uint32, groups [ClassCount][]model.Article) error {
	var wg sync.WaitGroup
	var errs [ClassCount]error

	for class, group := range groups {
		if len(group) == 0 {
			continue
		}
		wg.Go(func() {
			errs[class] = p.publishClass(clientID, k, articleClass(class), group)
		})
	}
	wg.Wait()
	return errors.Join(errs[:]...)
}

// sends batch k of one class to its queue
func (p *Parser) publishClass(clientID string, k uint32, class articleClass, group []model.Article) error {
	batch, err := inner.SerializeParsedArticlesBatchWithSeq(clientID, p.replicaID, k, group, false)
	if err != nil {
		return fmt.Errorf("serializing %s batch: %w", class, err)
	}
	if err := p.queues[class].SendWithKey(*batch, p.routingKey(class, k)); err != nil {
		return fmt.Errorf("publishing %s batch: %w", class, err)
	}
	return nil
}

func (p *Parser) routingKey(class articleClass, k uint32) string {
	if class == classQ1 {
		return strconv.Itoa(shard.Replica(k, p.resultsQ1Quantity))
	}
	return ""
}

// once every k of the client arrived: a ParsedEOF to each query replica
// with what it got from this replica
func (p *Parser) closeIfComplete(clientID string, res batchlog.Result) error {
	if !res.Complete {
		return nil
	}
	m := p.sentCountsOf(clientID)
	slog.Info("client complete, publishing ParsedEOF", "client", clientID, "q1", m.Q1, "bio", m.Bio, "abstract", m.Abstract, "sum_q5", m.SumQ5, "filter_q5", m.FilterQ5)

	err := p.sendPerReplica(p.queues[classQ1], m.Q1, func(n uint32) (*middleware.Message, error) {
		return inner.SerializeParsedEOF(clientID, p.replicaID, n, 0, 0)
	})
	if err != nil {
		return fmt.Errorf("publishing q1 ParsedEOF: %w", err)
	}
	err = p.sendPerReplica(p.finals.ResultsQ2, m.Bio, func(n uint32) (*middleware.Message, error) {
		return inner.SerializeParsedEOF(clientID, p.replicaID, 0, n, 0)
	})
	if err != nil {
		return fmt.Errorf("publishing bio ParsedEOF: %w", err)
	}
	if err := p.sendToPartitions(p.finals.WordsSharedQ3, clientID, m.Abstract); err != nil {
		return fmt.Errorf("publishing Q3 ParsedEOF: %w", err)
	}
	if err := p.sendToPartitions(p.finals.Top20Q4, clientID, m.Abstract); err != nil {
		return fmt.Errorf("publishing Q4 ParsedEOF: %w", err)
	}

	err = p.sendPerReplica(p.finals.SumQ5.EOFExchange, m.SumQ5, func(n uint32) (*middleware.Message, error) {
		return inner.SerializeParsedEOF(clientID, p.replicaID, 0, 0, n)
	})
	if err != nil {
		return fmt.Errorf("publishing sum_q5 ParsedEOF: %w", err)
	}
	err = p.sendPerReplica(p.finals.FilterQ5.EOFExchange, m.FilterQ5, func(n uint32) (*middleware.Message, error) {
		return inner.SerializeParsedEOF(clientID, p.replicaID, 0, 0, n)
	})
	if err != nil {
		return fmt.Errorf("publishing filter_q5 ParsedEOF: %w", err)
	}

	if err := p.log.Finish(clientID); err != nil {
		return err
	}
	delete(p.counts, clientID)
	return nil
}

// one ParsedEOF per replica j of a final node, with what it got (counts[j-1]),
// routed by j
func (p *Parser) sendPerReplica(queue middleware.Middleware, counts []uint32, eof func(n uint32) (*middleware.Message, error)) error {
	for j, n := range counts {
		msg, err := eof(n)
		if err != nil {
			return err
		}
		if err := queue.SendWithKey(*msg, strconv.Itoa(j+1)); err != nil {
			return err
		}
	}
	return nil
}

// every partition gets the total
func (p *Parser) sendToPartitions(parts Partitions, clientID string, abstract uint32) error {
	msg, err := inner.SerializeParsedEOF(clientID, p.replicaID, 0, 0, abstract)
	if err != nil {
		return err
	}
	for _, key := range parts.Keys {
		if err := parts.EOFExchange.SendWithKey(*msg, key); err != nil {
			return err
		}
	}
	return nil
}

// forwards the abort to every destination and finishes the client. forwarding
// first: if it dies before Finish the redelivery forwards it again, and below
// the tombstone drops the copy
func (p *Parser) abortClient(clientID string) error {
	slog.Info("aborting client in parser", "event", "CLIENT_ABORT_PROPAGATED", "client", clientID, "targets", "results_q1,images_downloader,tokenizer")

	abortMsg, err := inner.SerializeClientAbort(clientID)
	if err != nil {
		return err
	}
	for r := 1; r <= p.resultsQ1Quantity; r++ {
		if err := p.queues[classQ1].SendWithKey(*abortMsg, strconv.Itoa(r)); err != nil {
			return err
		}
	}
	if err := p.queues[classBio].SendWithKey(*abortMsg, "1"); err != nil {
		return err
	}
	if err := p.queues[classAbstract].SendWithKey(*abortMsg, "1"); err != nil {
		return err
	}

	if err := p.log.Finish(clientID); err != nil {
		return err
	}
	delete(p.counts, clientID)
	return nil
}

// classesOf returns every query class the article qualifies for
func classesOf(article model.Article) []articleClass {
	pre2021 := modifiedBefore2021(article.DateModified)
	var classes []articleClass
	if pre2021 && article.Language == "en" {
		classes = append(classes, classQ1)
	}
	if pre2021 && hasBioSection(article.Sections) {
		classes = append(classes, classBio)
	}
	if hasAbstract(article.Abstract) && (article.Language == "en" || article.Language == "fr") {
		classes = append(classes, classAbstract)
	}
	return classes
}

// project returns a copy of the article with only the fields each query consumes
func project(class articleClass, article model.Article) model.Article {
	switch class {
	case classQ1:
		return model.Article{URL: article.URL, DateModified: article.DateModified}
	case classBio:
		return model.Article{URL: article.URL, ImageURL: article.ImageURL, Name: article.Name}
	case classAbstract:
		return model.Article{
			URL:          article.URL,
			Language:     article.Language,
			DateModified: article.DateModified,
			Abstract:     article.Abstract,
		}
	}
	return model.Article{}
}

func groupByClass(articles []model.Article) [ClassCount][]model.Article {
	var groups [ClassCount][]model.Article
	for _, article := range articles {
		for _, class := range classesOf(article) {
			groups[class] = append(groups[class], project(class, article))
		}
	}
	return groups
}

func modifiedBefore2021(dateModified string) bool {
	year, ok := model.YearOf(dateModified)
	return ok && year <= 2020
}

func hasAbstract(abstract string) bool {
	return strings.TrimSpace(abstract) != ""
}

func hasBioSection(sections string) bool {
	var parsed []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal([]byte(sections), &parsed); err != nil {
		return false
	}
	for _, section := range parsed {
		name := strings.ToLower(strings.TrimSpace(section.Name))
		if bioSectionNames[name] {
			return true
		}
	}
	return false
}
