package parser

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/model"
)

// EOFRoutingKey is the topic routing key used to forward a client's end of
// stream to every results node regardless of its article filters.
const EOFRoutingKey = "eof"

var bioSectionNames = map[string]bool{
	"biography":  true,
	"biographie": true,
}

type Parser struct {
	publisher middleware.Middleware
}

func NewParser(publisher middleware.Middleware) *Parser {
	return &Parser{publisher: publisher}
}

func (p *Parser) Run(input middleware.Middleware) error {
	return input.StartConsuming(p.handleMessage)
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
	clientID, articles, isEOF, err := inner.DeserializeArticlesBatch(&msg)
	if err != nil {
		return fmt.Errorf("deserializing articles batch: %w", err)
	}

	if isEOF {
		slog.Info("EOF received, forwarding to results nodes", "client", clientID)
		eofMsg, err := inner.SerializeParsedArticlesBatch(clientID, nil, true)
		if err != nil {
			return fmt.Errorf("serializing EOF batch for client %s: %w", clientID, err)
		}
		if err := p.publisher.SendWithKey(*eofMsg, EOFRoutingKey); err != nil {
			return fmt.Errorf("publishing EOF batch for client %s: %w", clientID, err)
		}
		return nil
	}

	groups, keys := groupByRoutingKey(articles)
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
