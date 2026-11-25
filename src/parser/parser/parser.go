package parser

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

// ControlEOFKey is the key every replica binds its control queue to, so each
// report reaches all of them.
const ControlEOFKey = "eof"

var bioSectionNames = map[string]bool{
	"biography":  true,
	"biographie": true,
}

// articleClass identifies one of the downstream query queues the parser
// feeds directly: Q1 (pre-2021 English articles), Q2 (pre-2021 biographies)
// and the abstracts consumed by the tokenizer (Q3/Q4/Q5).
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

// classCounts tracks, per client, how many batches this replica published
// towards each downstream query class.
type classCounts struct {
	Q1       uint32
	Bio      uint32
	Abstract uint32
	dirty    uint32
}

func encodeClassCounts(w *state.Writer, c classCounts) {
	w.WriteUint32(c.Q1)
	w.WriteUint32(c.Bio)
	w.WriteUint32(c.Abstract)
}

func decodeClassCounts(r *state.Reader) classCounts {
	return classCounts{
		Q1:       r.ReadUint32(),
		Bio:      r.ReadUint32(),
		Abstract: r.ReadUint32(),
	}
}

func (c *classCounts) add(class articleClass) {
	switch class {
	case classQ1:
		c.Q1++
	case classBio:
		c.Bio++
	case classAbstract:
		c.Abstract++
	}
	c.dirty++
}

func (c *classCounts) get(class articleClass) uint32 {
	switch class {
	case classQ1:
		return c.Q1
	case classBio:
		return c.Bio
	case classAbstract:
		return c.Abstract
	}
	return 0
}

type Parser struct {
	queues            [ClassCount]middleware.Middleware
	control           middleware.Middleware
	tracker           *stagesync.Tracker
	countsStore       *state.ClientStore[classCounts]
	aborted           *state.ExpiringSet
	replicaID         int
	resultsQ1Quantity int
	mu                sync.Mutex
	counts            map[string]*classCounts
}

// NewParser creates a Parser with default single-upstream and single-Q1-target settings.
func NewParser(queues [ClassCount]middleware.Middleware, control middleware.Middleware, replicaID int) *Parser {
	return NewParserWithQuantities(queues, control, replicaID, 1, 1)
}

// NewParserWithQuantities creates a Parser configured with the cluster's parser
// replica count (upstreams for stagesync when each replica owns an exclusive queue)
// and results_q1 replica count for deterministic Q1 routing.
func NewParserWithQuantities(queues [ClassCount]middleware.Middleware, control middleware.Middleware, replicaID, parserQuantity, resultsQ1Quantity int) *Parser {
	if parserQuantity <= 0 {
		parserQuantity = 1
	}
	if resultsQ1Quantity <= 0 {
		resultsQ1Quantity = 1
	}
	dir := state.ResolveDir("parser", replicaID)
	tracker, err := stagesync.NewPersistent(replicaID, parserQuantity, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(replicaID, parserQuantity)
	}
	countsStore := state.NewClientStore[classCounts](filepath.Join(dir, "counts"), encodeClassCounts, decodeClassCounts)
	counts := make(map[string]*classCounts)
	if loaded, err := countsStore.LoadAll(); err == nil {
		for cid, val := range loaded {
			v := val
			counts[cid] = &v
		}
		if len(counts) > 0 {
			slog.Info("recovered parser counts from disk", "clients", len(counts))
		}
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		slog.Error("failed to load aborted clients set, using in-memory", "err", err)
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	return &Parser{
		queues:            queues,
		control:           control,
		tracker:           tracker,
		countsStore:       countsStore,
		aborted:           aborted,
		replicaID:         replicaID,
		resultsQ1Quantity: resultsQ1Quantity,
		counts:            counts,
	}
}

func (p *Parser) Run(input middleware.Middleware) error {
	defer p.flushState()
	shutdown.StopConsumingOnSignal(input)
	shutdown.StopConsumingOnSignal(p.control)

	var wg sync.WaitGroup
	wg.Go(func() {
		if err := p.control.StartConsuming(p.handleControlMessage); err != nil {
			slog.Error("while consuming control exchange", "err", err)
		}
	})

	err := input.StartConsuming(p.handleMessage)

	if stopErr := p.control.StopConsuming(); stopErr != nil {
		slog.Error("while stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (p *Parser) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if err := p.process(msg); err != nil {
		slog.Error("processing message, will be requeued", "err", err)
		nack()
		return
	}
	ack()
}

func (p *Parser) process(msg middleware.Message) error {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientID, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("deserializing ClientAbort: %w", err)
		}
		return p.abortClient(clientID)
	}

	clientID, articles, isEOF, expected, sourceID, seqNum, err := inner.DeserializeArticlesBatchWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("deserializing articles batch: %w", err)
	}
	if p.aborted != nil && p.aborted.Has(clientID) {
		return nil
	}

	if isEOF {
		slog.Info("upstream EOF received", "client", clientID, "source", sourceID, "expected", expected)
		res := p.tracker.RecordUpstreamEOF(clientID, sourceID, expected)
		return p.act(clientID, res)
	}

	if err := p.publishGroups(clientID, seqNum, articles); err != nil {
		return err
	}
	// count the batch only after its groups were published, so a closed client
	// implies every replica already published everything it consumed
	res := p.tracker.RecordData(clientID)
	return p.act(clientID, res)
}

// publishGroups classifies the batch and publishes one message per non-empty
// query class, each in its own goroutine so the queues are fed in parallel.
func (p *Parser) publishGroups(clientID string, seqNum uint32, articles []model.Article) error {
	groups := groupByClass(articles)

	// count before publishing so the counts are visible as soon as the
	// messages could be consumed downstream
	p.mu.Lock()
	c, ok := p.counts[clientID]
	if !ok {
		c = &classCounts{}
		p.counts[clientID] = c
	}
	for class := range ClassCount {
		if len(groups[class]) > 0 {
			c.add(class)
		}
	}
	if c.dirty >= stagesync.DefaultFlushEvery {
		_ = p.countsStore.Save(clientID, *c)
		c.dirty = 0
	}
	p.mu.Unlock()

	var wg sync.WaitGroup
	errs := make(chan error, ClassCount)
	for class := range ClassCount {
		group := groups[class]
		if len(group) == 0 {
			continue
		}
		wg.Add(1)
		go func(class articleClass, group []model.Article) {
			defer wg.Done()
			batch, err := inner.SerializeParsedArticlesBatchWithSeq(clientID, p.replicaID, seqNum, group, false)
			if err != nil {
				errs <- fmt.Errorf("serializing %s batch: %w", class, err)
				return
			}
			if class == classQ1 {
				target := 1
				if p.resultsQ1Quantity > 1 && seqNum > 0 {
					target = int((seqNum-1)%uint32(p.resultsQ1Quantity)) + 1
				}
				if err := p.queues[class].SendWithKey(*batch, strconv.Itoa(target)); err != nil {
					errs <- fmt.Errorf("publishing %s batch: %w", class, err)
				}
				return
			}
			if err := p.queues[class].Send(*batch); err != nil {
				errs <- fmt.Errorf("publishing %s batch: %w", class, err)
			}
		}(class, group)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		return err
	}

	slog.Debug("batch published", "client", clientID, "articles", len(articles))
	return nil
}

func (p *Parser) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientID, replicaID, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("while deserializing report", "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientID, "origin", replicaID, "received", received, "eofs", eofs, "expected", expected)

	res := p.tracker.HandleReport(clientID, stagesync.Report{ReplicaID: replicaID, Received: received, Eofs: eofs, Expected: expected})
	if err := p.act(clientID, res); err != nil {
		slog.Error("while handling report", "err", err)
		nack()
		return
	}
	ack()
}

// act publishes the report broadcast and, when the tracker closed the client,
// this replica's closure message in every query queue: a ParsedEOF with the
// replica id and the per-class batch counts, so every downstream stage can
// tell the parser replicas apart when counting closure EOFs.
func (p *Parser) act(clientID string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := p.publishReport(clientID, res.Broadcast); err != nil {
			return err
		}
	}
	if !res.Closed {
		return nil
	}

	p.mu.Lock()
	c := p.counts[clientID]
	delete(p.counts, clientID)
	p.mu.Unlock()
	if c == nil {
		c = &classCounts{}
	}

	slog.Info("client closed, publishing closure", "client", clientID, "q1", c.get(classQ1), "bio", c.get(classBio), "abstract", c.get(classAbstract))

	closures := make([]func() error, 0, ClassCount)
	for class := range ClassCount {
		closures = append(closures, func() error {
			msg, err := inner.SerializeParsedEOF(clientID, p.replicaID, c.Q1, c.Bio, c.Abstract)
			if err != nil {
				return fmt.Errorf("serializing %s closure: %w", class, err)
			}
			if err := p.queues[class].SendWithKey(*msg, "1"); err != nil {
				return fmt.Errorf("publishing %s closure: %w", class, err)
			}
			return nil
		})
	}

	var wg sync.WaitGroup
	errs := make(chan error, len(closures))
	for _, closure := range closures {
		wg.Add(1)
		go func(closure func() error) {
			defer wg.Done()
			if err := closure(); err != nil {
				errs <- err
			}
		}(closure)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		return err
	}

	_ = p.countsStore.Drop(clientID)
	p.tracker.Finish(clientID)
	return nil
}

func (p *Parser) abortClient(clientID string) error {
	if p.aborted != nil && !p.aborted.Add(clientID) {
		return nil
	}
	slog.Info("aborting client in parser", "client", clientID)

	p.mu.Lock()
	delete(p.counts, clientID)
	_ = p.countsStore.Drop(clientID)
	p.mu.Unlock()
	p.tracker.Drop(clientID)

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
	return p.queues[classAbstract].SendWithKey(*abortMsg, "1")
}

func (p *Parser) flushState() {
	p.mu.Lock()
	for cid, c := range p.counts {
		if c.dirty == 0 {
			continue
		}
		if err := p.countsStore.Save(cid, *c); err != nil {
			slog.Error("while saving parser counts", "client", cid, "err", err)
		}
		c.dirty = 0
	}
	p.mu.Unlock()
	if err := p.tracker.Flush(); err != nil {
		slog.Error("while flushing tracker state", "err", err)
	}
}

func (p *Parser) publishReport(clientID string, r *stagesync.Report) error {
	msg, err := inner.SerializeStageEOF(clientID, r.ReplicaID, r.Received, r.Eofs, r.Expected)
	if err != nil {
		return err
	}
	return p.control.SendWithKey(*msg, ControlEOFKey)
}

// classesOf returns every query class the article qualifies for; the parser
// publishes it to each corresponding queue.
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

// project returns a copy of the article with only the fields the given query
// class consumes. Sections never leaves the parser: it only drives routing.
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
