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
		slog.Info("EOF received, nothing published", "client", clientID)
		return nil
	}

	for _, article := range articles {
		parsed, err := inner.SerializeParsedArticle(clientID, article)
		if err != nil {
			return fmt.Errorf("serializing article %q: %w", article.URL, err)
		}
		if err := p.publisher.SendWithKey(*parsed, RoutingKey(article)); err != nil {
			return fmt.Errorf("publishing article %q with key %q: %w", article.URL, RoutingKey(article), err)
		}
	}

	slog.Debug("batch published", "client", clientID, "articles", len(articles))
	return nil
}

// RoutingKey builds the topic routing key for an article:
// pre2021.language.has_abstract.has_bio (all booleans as "true"/"false").
func RoutingKey(a model.Article) string {
	return strings.Join([]string{
		strconv.FormatBool(modifiedBefore2021(a.DateModified)),
		a.Language,
		strconv.FormatBool(hasAbstract(a.Abstract)),
		strconv.FormatBool(hasBioSection(a.Sections)),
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
