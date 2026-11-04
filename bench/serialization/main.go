// Command serialization compares two ways for the parser to feed results_q1,
// the tokenizer and filter_bio:
//
//   - shared:    one full article (7 fields) per routing key on the topic
//     exchange; the broker copies it to every bound queue (what we do today).
//   - projected: the parser serializes one message per destination with only
//     the fields that destination uses, sent by topic key or straight to a queue.
//
// -mode=sizes only counts bytes (no RabbitMQ). The other modes push the
// dataset through RabbitMQ with the project's middleware and time it.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"text/tabwriter"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/parser/parser"
)

const (
	modeSharedTopic     = "shared-topic"
	modeProjectedTopic  = "projected-topic"
	modeProjectedQueues = "projected-queues"
)

var rabbitModes = []string{modeSharedTopic, modeProjectedTopic, modeProjectedQueues}

func main() {
	mode := flag.String("mode", "sizes", "sizes | shared-topic | projected-topic | projected-queues | all")
	host := flag.String("host", "localhost", "RabbitMQ host")
	port := flag.Int("port", 5672, "RabbitMQ port")
	dataset := flag.String("dataset", "", "parquet file from the Kaggle dataset (default: synthetic articles)")
	n := flag.Int("n", 20000, "articles to use")
	batchSize := flag.Int("batch", 100, "articles per batch from the gateway")
	abstractLen := flag.Int("abstract-len", 800, "synthetic: average abstract bytes")
	sectionsLen := flag.Int("sections-len", 4000, "synthetic: average sections JSON bytes")
	repeat := flag.Int("repeat", 3, "rounds per mode (modes alternate to spread out noise)")
	timeout := flag.Duration("timeout", 3*time.Minute, "max time per run")
	flag.Parse()

	arts, err := loadArticles(*dataset, *n, *abstractLen, *sectionsLen)
	if err != nil {
		log.Fatalf("loading articles: %v", err)
	}
	rs := route(arts)
	bs := batches(rs, *batchSize)
	printMix(rs, len(bs))

	switch *mode {
	case "sizes":
		printSizes(bs)
		return
	case "all":
	case modeSharedTopic, modeProjectedTopic, modeProjectedQueues:
		rabbitModes = []string{*mode}
	default:
		log.Fatalf("unknown mode %q", *mode)
	}

	printSizes(bs)
	cs := middleware.ConnSettings{Hostname: *host, Port: *port}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "mode\tround\ttotal\tparser encode\tparser publish\tpublished MB\tq1 MB\tq1 decode\tabstract MB\tabstract decode\tbio MB\tbio decode\t")
	for round := 1; round <= *repeat; round++ {
		for _, m := range rabbitModes {
			res, err := runRabbit(m, bs, cs, *timeout)
			if err != nil {
				log.Fatalf("%s: %v", m, err)
			}
			fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\t%.1f\t", m, round, ms(res.total), ms(res.encode), ms(res.publish), mb(res.published))
			for _, d := range destinations {
				fmt.Fprintf(tw, "%.1f\t%s\t", mb(res.consumers[d].bytes), ms(res.consumers[d].decode))
			}
			fmt.Fprintln(tw)
			tw.Flush()
		}
	}
}

func printMix(rs []routed, nBatches int) {
	count := map[string]int{}
	for _, r := range rs {
		for _, d := range destinations {
			if r.dests[d] {
				count[d]++
			}
		}
	}
	fmt.Printf("%d articles in %d batches -> q1 %d, abstract %d, bio %d\n\n", len(rs), nBatches, count[destQ1], count[destAbstract], count[destBio])
}

func printSizes(bs [][]routed) {
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "strategy\tmsgs published\tpublished MB\tdelivered MB\tq1 MB\tabstract MB\tbio MB\t")
	for _, s := range []struct {
		name    string
		produce func(string, []routed) []outMsg
	}{{"shared", produceShared}, {"projected", produceProjected}} {
		msgs, published, delivered := 0, 0, 0
		perDest := map[string]int{}
		for _, batch := range bs {
			for _, m := range s.produce("client", batch) {
				msgs++
				published += len(m.body)
				for _, d := range m.receivers {
					delivered += len(m.body)
					perDest[d] += len(m.body)
				}
			}
		}
		fmt.Fprintf(tw, "%s\t%d\t%.1f\t%.1f\t%.1f\t%.1f\t%.1f\t\n", s.name, msgs, mb(published), mb(delivered),
			mb(perDest[destQ1]), mb(perDest[destAbstract]), mb(perDest[destBio]))
	}
	tw.Flush()
	fmt.Println()
}

type consumerStats struct {
	msgs, articles, bytes int
	decode                time.Duration
	end                   time.Time
}

type runResult struct {
	total, encode, publish time.Duration
	published              int
	consumers              map[string]*consumerStats
}

func runRabbit(mode string, bs [][]routed, cs middleware.ConnSettings, timeout time.Duration) (runResult, error) {
	runID := strconv.FormatInt(time.Now().UnixNano(), 36)
	exchange := "bench." + runID
	queueOf := func(d string) string { return "bench." + runID + "." + d }
	defer cleanup(cs, exchange, queueOf)

	// Consumers first: their queues must exist before the first publish (D11).
	consumers := map[string]middleware.Middleware{}
	defer func() {
		for _, m := range consumers {
			_ = m.Close()
		}
	}()
	for _, d := range destinations {
		var m middleware.Middleware
		var err error
		switch mode {
		case modeSharedTopic:
			keys := append(append([]string{}, sharedBindings[d]...), parser.EOFRoutingKey)
			m, err = middleware.CreateTopicConsumerMiddleware(exchange, queueOf(d), keys, cs)
		case modeProjectedTopic:
			m, err = middleware.CreateTopicConsumerMiddleware(exchange, queueOf(d), []string{d}, cs)
		case modeProjectedQueues:
			m, err = middleware.CreateQueueMiddleware(queueOf(d), cs)
		}
		if err != nil {
			return runResult{}, fmt.Errorf("creating %s consumer: %w", d, err)
		}
		consumers[d] = m
	}

	produce, publish, closeProducer, err := newProducer(mode, exchange, queueOf, cs)
	if err != nil {
		return runResult{}, err
	}
	defer closeProducer()

	res := runResult{consumers: map[string]*consumerStats{}}
	var wg sync.WaitGroup
	for _, d := range destinations {
		st := &consumerStats{}
		res.consumers[d] = st
		m := consumers[d]
		p := full
		if mode != modeSharedTopic {
			p = projections[d]
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := m.StartConsuming(func(msg middleware.Message, ack func(), _ func()) {
				t0 := time.Now()
				_, arts, isEOF, err := decodeBatch(p, []byte(msg.Body))
				st.decode += time.Since(t0)
				ack()
				if err != nil {
					log.Printf("%s: decoding: %v", d, err)
					return
				}
				if isEOF {
					st.end = time.Now()
					go m.StopConsuming()
					return
				}
				st.msgs++
				st.bytes += len(msg.Body)
				st.articles += len(arts)
			})
			if err != nil {
				log.Printf("%s: consuming: %v", d, err)
			}
		}()
	}

	start := time.Now()
	for _, batch := range bs {
		t0 := time.Now()
		msgs := produce(batch)
		res.encode += time.Since(t0)
		t1 := time.Now()
		for _, m := range msgs {
			if err := publish(m); err != nil {
				return runResult{}, fmt.Errorf("publishing: %w", err)
			}
			res.published += len(m.body)
		}
		res.publish += time.Since(t1)
	}
	if err := publishEOFs(mode, publish); err != nil {
		return runResult{}, err
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(timeout):
		return runResult{}, errors.New("timed out waiting for consumers' EOF")
	}
	for _, st := range res.consumers {
		if d := st.end.Sub(start); d > res.total {
			res.total = d
		}
	}
	return res, nil
}

func newProducer(mode, exchange string, queueOf func(string) string, cs middleware.ConnSettings) (
	produce func([]routed) []outMsg, publish func(outMsg) error, closeAll func(), err error) {

	produce = func(b []routed) []outMsg { return produceProjected("client", b) }
	if mode == modeSharedTopic {
		produce = func(b []routed) []outMsg { return produceShared("client", b) }
	}

	if mode == modeProjectedQueues {
		queues := map[string]middleware.Middleware{}
		closeAll = func() {
			for _, q := range queues {
				_ = q.Close()
			}
		}
		for _, d := range destinations {
			q, err := middleware.CreateQueueMiddleware(queueOf(d), cs)
			if err != nil {
				closeAll()
				return nil, nil, nil, fmt.Errorf("creating %s queue producer: %w", d, err)
			}
			queues[d] = q
		}
		publish = func(m outMsg) error { return queues[m.key].Send(middleware.Message{Body: string(m.body)}) }
		return produce, publish, closeAll, nil
	}

	ex, err := middleware.CreateTopicExchangeMiddleware(exchange, cs)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("creating topic producer: %w", err)
	}
	publish = func(m outMsg) error { return ex.SendWithKey(middleware.Message{Body: string(m.body)}, m.key) }
	return produce, publish, func() { _ = ex.Close() }, nil
}

func publishEOFs(mode string, publish func(outMsg) error) error {
	if mode == modeSharedTopic {
		return publish(outMsg{key: parser.EOFRoutingKey, body: encodeBatch(full, "client", nil, true)})
	}
	for _, d := range destinations {
		if err := publish(outMsg{key: d, body: encodeBatch(projections[d], "client", nil, true)}); err != nil {
			return err
		}
	}
	return nil
}

// cleanup deletes the run's queues and exchange; the middleware never deletes them.
func cleanup(cs middleware.ConnSettings, exchange string, queueOf func(string) string) {
	conn, err := amqp.Dial(fmt.Sprintf("amqp://guest:guest@%s:%d/", cs.Hostname, cs.Port))
	if err != nil {
		return
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return
	}
	defer ch.Close()
	for _, d := range destinations {
		_, _ = ch.QueueDelete(queueOf(d), false, false, false)
	}
	_ = ch.ExchangeDelete(exchange, false, false)
}

func ms(d time.Duration) string { return fmt.Sprintf("%.0fms", float64(d)/float64(time.Millisecond)) }
func mb(b int) float64          { return float64(b) / 1e6 }
