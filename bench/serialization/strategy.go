package main

import (
	"strings"

	"tp-wikimedia/common/model"
	"tp-wikimedia/parser/parser"
)

// Destinations downstream of the parser.
const (
	destQ1       = "q1"       // results_q1
	destAbstract = "abstract" // tokenizer (Q3, Q4, Q5)
	destBio      = "bio"      // filter_bio (Q2)
)

var destinations = []string{destQ1, destAbstract, destBio}

// sharedBindings are the topic patterns each consumer binds today (q1.BindingKeys,
// tokenizer.AbstractBindingKeys; bio is the planned "<=2020 with bio" filter).
var sharedBindings = map[string][]string{
	destQ1:       {"true.en.*.*"},
	destAbstract: {"*.en.true.*", "*.fr.true.*"},
	destBio:      {"true.*.*.true"},
}

var projections = map[string]projection{
	destQ1:       q1Proj,
	destAbstract: abstractProj,
	destBio:      bioProj,
}

// routed is an article with its routing key already computed by the real
// parser, so the (identical) hasBio JSON parse stays out of the measurement.
type routed struct {
	article model.Article
	key     string
	dests   map[string]bool
}

func route(articles []model.Article) []routed {
	out := make([]routed, len(articles))
	for i, a := range articles {
		key := parser.RoutingKey(a)
		parts := strings.Split(key, ".") // <pre2021>.<lang>.<hasAbstract>.<hasBio>
		pre, lang, abs, bio := parts[0] == "true", parts[1], parts[2] == "true", parts[3] == "true"
		out[i] = routed{
			article: a,
			key:     key,
			dests: map[string]bool{
				destQ1:       pre && lang == "en",
				destAbstract: abs && (lang == "en" || lang == "fr"),
				destBio:      pre && bio,
			},
		}
	}
	return out
}

// outMsg is one publish: a routing key (topic) or a destination (queues) plus its body.
type outMsg struct {
	key  string // topic routing key for shared; destination name for projected
	body []byte
	// receivers are the destinations the broker will deliver this body to.
	receivers []string
}

// produceShared is what the parser does today: group by routing key and send
// the full article once per group; the broker copies it to every bound queue.
func produceShared(clientID string, batch []routed) []outMsg {
	groups := map[string][]*model.Article{}
	var keys []string
	recv := map[string][]string{}
	for i := range batch {
		r := &batch[i]
		if _, ok := groups[r.key]; !ok {
			keys = append(keys, r.key)
			for _, d := range destinations {
				if r.dests[d] {
					recv[r.key] = append(recv[r.key], d)
				}
			}
		}
		groups[r.key] = append(groups[r.key], &r.article)
	}
	out := make([]outMsg, 0, len(keys))
	for _, k := range keys {
		if len(recv[k]) == 0 {
			continue // nobody binds this key: the broker would drop it
		}
		out = append(out, outMsg{key: k, body: encodeBatch(full, clientID, groups[k], false), receivers: recv[k]})
	}
	return out
}

// produceProjected builds one message per destination with only the fields that
// destination uses.
func produceProjected(clientID string, batch []routed) []outMsg {
	out := make([]outMsg, 0, len(destinations))
	for _, d := range destinations {
		var arts []*model.Article
		for i := range batch {
			if batch[i].dests[d] {
				arts = append(arts, &batch[i].article)
			}
		}
		if len(arts) == 0 {
			continue
		}
		out = append(out, outMsg{key: d, body: encodeBatch(projections[d], clientID, arts, false), receivers: []string{d}})
	}
	return out
}

func batches(rs []routed, size int) [][]routed {
	var out [][]routed
	for i := 0; i < len(rs); i += size {
		out = append(out, rs[i:min(i+size, len(rs))])
	}
	return out
}
