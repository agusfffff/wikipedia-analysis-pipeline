package parser

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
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
	q1       uint32
	bio      uint32
	abstract uint32
}

func (c *classCounts) add(class articleClass) {
	switch class {
	case classQ1:
		c.q1++
	case classBio:
		c.bio++
	case classAbstract:
		c.abstract++
	}
}

func (c *classCounts) get(class articleClass) uint32 {
	switch class {
	case classQ1:
		return c.q1
	case classBio:
		return c.bio
	case classAbstract:
		return c.abstract
	}
	return 0
}

type Parser struct {
	queues    [ClassCount]middleware.Middleware
	control   middleware.Middleware
	tracker   *stagesync.Tracker
	replicaID int
	mu        sync.Mutex
	counts    map[string]*classCounts
}

// NewParser creates a Parser that coordinates client closure with its
// replicas through the control exchange and publishes each article to every
// downstream query queue it qualifies for. A client sends exactly one EOF
// (via the gateway that handled it), so the stage closes after consuming
// that single EOF and every announced batch, no matter how many gateways
// serve the system.
func NewParser(queues [ClassCount]middleware.Middleware, control middleware.Middleware, replicaID int) *Parser {
	return &Parser{
		queues:    queues,
		control:   control,
		tracker:   stagesync.New(replicaID, 1),
		replicaID: replicaID,
		counts:    make(map[string]*classCounts),
	}
}

func (p *Parser) Run(input middleware.Middleware) error {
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
	clientID, articles, isEOF, expected, sourceID, err := inner.DeserializeArticlesBatch(&msg)
	if err != nil {
		return fmt.Errorf("deserializing articles batch: %w", err)
	}

	if isEOF {
		slog.Info("upstream EOF received", "client", clientID, "source", sourceID, "expected", expected)
		res := p.tracker.RecordUpstreamEOF(clientID, sourceID, expected)
		return p.act(clientID, res)
	}

	if err := p.publishGroups(clientID, articles); err != nil {
		return err
	}
	// count the batch only after its groups were published, so a closed client
	// implies every replica already published everything it consumed
	res := p.tracker.RecordData(clientID)
	return p.act(clientID, res)
}

// publishGroups classifies the batch and publishes one message per non-empty
// query class, each in its own goroutine so the queues are fed in parallel.
func (p *Parser) publishGroups(clientID string, articles []model.Article) error {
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
			batch, err := inner.SerializeParsedArticlesBatch(clientID, group, false)
			if err != nil {
				errs <- fmt.Errorf("serializing %s batch: %w", class, err)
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
// per-class batch count for Q1 and Q2, and a batch EOF for the tokenizer's
// queue so it can propagate the client's closure downstream.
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
			var msg *middleware.Message
			var err error
			if class == classAbstract {
				msg, err = inner.SerializeParsedArticlesBatch(clientID, nil, true)
			} else {
				msg, err = inner.SerializeParsedEOF(clientID, p.replicaID, c.q1, c.bio, c.abstract)
			}
			if err != nil {
				return fmt.Errorf("serializing %s closure: %w", class, err)
			}
			if err := p.queues[class].Send(*msg); err != nil {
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

	p.tracker.Finish(clientID)
	return nil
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
	year, ok := extractYear(dateModified)
	return ok && year <= 2020
}

func extractYear(s string) (int, bool) {
	// The dataset stores date_modified as a parquet TIMESTAMP, which the
	// reader surfaces as epoch milliseconds in string form.
	if millis, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil && millis > 1_000_000_000_000 {
		return time.UnixMilli(millis).UTC().Year(), true
	}
	if len(s) >= 4 {
		if year, err := strconv.Atoi(s[:4]); err == nil {
			return year, true
		}
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.Year(), true
	}
	return 0, false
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
