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

// EOFRoutingKey is the topic routing key used to forward a client's closure
// report to every downstream consumer regardless of its article filters.
const EOFRoutingKey = "eof"

var bioSectionNames = map[string]bool{
	"biography":  true,
	"biographie": true,
}

// classCounts tracks, per client, how many batches this replica published
// towards each downstream query class: Q1 (pre-2021 English articles), Q2
// (pre-2021 biographies) and the abstracts consumed by the tokenizer (Q3/Q4/Q5).
type classCounts struct {
	q1       uint32
	bio      uint32
	abstract uint32
}

type Parser struct {
	publisher middleware.Middleware
	control   middleware.Middleware
	tracker   *stagesync.Tracker
	replicaID int
	mu        sync.Mutex
	counts    map[string]*classCounts
}

// NewParser creates a Parser that coordinates client closure with its
// replicas through the control exchange. A client sends exactly one EOF (via
// the gateway that handled it), so the stage closes after consuming that
// single EOF and every announced batch, no matter how many gateways serve
// the system.
func NewParser(publisher, control middleware.Middleware, replicaID int) *Parser {
	return &Parser{
		publisher: publisher,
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
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := p.control.StartConsuming(p.handleControlMessage); err != nil {
			slog.Error("while consuming control exchange", "err", err)
		}
	}()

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

// publishGroups splits the batch by routing key, publishes one message per
// key and counts each published message towards its query classes.
func (p *Parser) publishGroups(clientID string, articles []model.Article) error {
	groups, keys := groupByRoutingKey(articles)
	if err := p.countClasses(clientID, keys); err != nil {
		return err
	}
	for _, key := range keys {
		batch, err := inner.SerializeParsedArticlesBatch(clientID, groups[key], false)
		if err != nil {
			return fmt.Errorf("serializing batch for key %q: %w", key, err)
		}
		if err := p.publisher.SendWithKey(*batch, key); err != nil {
			return fmt.Errorf("publishing batch with key %q: %w", key, err)
		}
	}

	slog.Debug("batch published", "client", clientID, "articles", len(articles), "groups", len(keys))
	return nil
}

// countClasses must run before publishing so the counts are visible as soon
// as the messages could be consumed downstream.
func (p *Parser) countClasses(clientID string, keys []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	c, ok := p.counts[clientID]
	if !ok {
		c = &classCounts{}
		p.counts[clientID] = c
	}
	for _, key := range keys {
		parts := strings.Split(key, ".")
		if len(parts) != 4 {
			return fmt.Errorf("malformed routing key %q", key)
		}
		if parts[0] == "true" && parts[1] == "en" {
			c.q1++
		}
		if parts[0] == "true" && parts[3] == "true" {
			c.bio++
		}
		if parts[2] == "true" && (parts[1] == "en" || parts[1] == "fr") {
			c.abstract++
		}
	}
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
// this replica's ParsedEOF with its per-class batch counts.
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

	var q1, bio, abstract uint32
	if c != nil {
		q1, bio, abstract = c.q1, c.bio, c.abstract
	}
	slog.Info("client closed, publishing ParsedEOF", "client", clientID, "q1", q1, "bio", bio, "abstract", abstract)

	msg, err := inner.SerializeParsedEOF(clientID, p.replicaID, q1, bio, abstract)
	if err != nil {
		return err
	}
	if err := p.publisher.SendWithKey(*msg, EOFRoutingKey); err != nil {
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

func groupByRoutingKey(articles []model.Article) (map[string][]model.Article, []string) {
	groups := make(map[string][]model.Article)
	var keys []string
	for _, article := range articles {
		key := RoutingKey(article)
		if _, seen := groups[key]; !seen {
			keys = append(keys, key)
		}
		groups[key] = append(groups[key], article)
	}
	return groups, keys
}

func RoutingKey(article model.Article) string {
	return strings.Join([]string{
		strconv.FormatBool(modifiedBefore2021(article.DateModified)),
		article.Language,
		strconv.FormatBool(hasAbstract(article.Abstract)),
		strconv.FormatBool(hasBioSection(article.Sections)),
	}, ".")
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
