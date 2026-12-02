package sum

import (
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"

	"tp-wikimedia/common/batchlog"
	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/state"
)

type SumConfig struct {
	Id             int
	MomHost        string
	MomPort        int
	InputQueue     string
	SumQuantity    int
	ParserQuantity int
	JoinQuantity   int
	JoinPrefix     string
	StateDir       string
}

// words and articles (before 2021) of one client on this replica
type partial struct {
	Sum int64
	N   int64
}

// Sum is one replica of sum_q5: it gets the batches k of Abstract with
// shard.Replica(k, SumQuantity) == its id (count_words routes them that way)
// and saves each one in batchlog. once every parser replica sent its
// ParsedEOF and all of the batches arrived, it sends its partial to the
// avg_joiner of the client
type Sum struct {
	id             int
	log            *batchlog.Log
	inputQueue     middleware.Middleware
	joinsExchange  middleware.Middleware
	joinQuantity   int
	joinPrefix     string
	clientPartials map[string]*partial
}

func NewSum(config SumConfig, inputQueue, joinsExchange middleware.Middleware) (*Sum, error) {
	dir := config.StateDir
	if dir == "" {
		dir = state.ResolveDir("sum_q5", config.Id)
	}
	parserQuantity := max(config.ParserQuantity, 1)
	sumQuantity := max(config.SumQuantity, 1)

	sum := &Sum{
		id:             config.Id,
		inputQueue:     inputQueue,
		joinsExchange:  joinsExchange,
		joinQuantity:   max(config.JoinQuantity, 1),
		joinPrefix:     config.JoinPrefix,
		clientPartials: make(map[string]*partial),
	}

	log, err := batchlog.Open(dir, parserQuantity, sumQuantity, sum.add)
	if err != nil {
		return nil, fmt.Errorf("opening batchlog: %w", err)
	}
	sum.log = log
	return sum, nil
}

func (sum *Sum) Run() error {
	defer sum.closeAll()
	shutdown.StopConsumingOnSignal(sum.inputQueue)
	return sum.inputQueue.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		sum.handleMessage(msg, ack, nack)
	})
}

func (sum *Sum) handleMessage(msg middleware.Message, ack func(), nack func()) {
	err := sum.process(msg)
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

func (sum *Sum) process(msg middleware.Message) error {
	if len(msg.Body) == 0 {
		return fmt.Errorf("%w: empty", inner.ErrMalformed)
	}

	switch msg.Body[0] {
	case inner.MsgCountWordsSum:
		return sum.handleDataMessage(msg)
	case inner.MsgParsedEOF:
		return sum.handleParsedEOF(msg)
	case inner.MsgClientAbort:
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			return fmt.Errorf("%w: deserializing ClientAbort: %w", inner.ErrMalformed, err)
		}
		return sum.abortClient(clientId)
	default:
		slog.Warn("unknown message type, dropping", "type", msg.Body[0])
		return nil
	}
}

// batch k from count_words: logs its sum and articles
func (sum *Sum) handleDataMessage(msg middleware.Message) error {
	clientId, origin, k, batchSum, n, _, _, err := inner.DeserializeCountWordsSumWithSeq(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing count words sum: %w", inner.ErrMalformed, err)
	}

	slog.Debug("batch received", "client", clientId, "origin", origin, "k", k, "sum", batchSum, "articles", n)

	effect := encodeEffect(batchSum, n)
	res, err := sum.log.Batch(clientId, k, effect)
	if err != nil {
		return fmt.Errorf("saving batch %d of client %s: %w", k, clientId, err)
	}

	if !res.Duplicate {
		sum.add(clientId, effect)
	}
	return sum.closeIfDone(clientId, res)
}

// how many abstract batches a parser replica sent to this replica
func (sum *Sum) handleParsedEOF(msg middleware.Message) error {
	clientId, parser, _, _, abstract, err := inner.DeserializeParsedEOF(&msg)
	if err != nil {
		return fmt.Errorf("%w: deserializing ParsedEOF: %w", inner.ErrMalformed, err)
	}

	slog.Info("ParsedEOF received", "client", clientId, "parser", parser, "abstract", abstract)

	res, err := sum.log.SentCount(clientId, strconv.Itoa(parser), abstract)
	if err != nil {
		return fmt.Errorf("saving ParsedEOF of client %s: %w", clientId, err)
	}
	return sum.closeIfDone(clientId, res)
}

// effect of a batch: its sum of words and its articles
func encodeEffect(batchSum, n int64) []byte {
	w := binio.NewWriter()
	w.WriteInt64(batchSum)
	w.WriteInt64(n)
	return w.Bytes()
}

// adds a saved batch to the client partial
func (sum *Sum) add(clientId string, effect []byte) {
	r := binio.NewReader(effect)
	batchSum := r.ReadInt64()
	n := r.ReadInt64()
	if err := r.Err(); err != nil {
		slog.Error("corrupt sum_q5 effect, skipping", "client", clientId, "err", err)
		return
	}

	p := sum.getPartial(clientId)
	p.Sum += batchSum
	p.N += n
}

// all batches recv -> sends the partial and drops the client
// the partial is the same on a retry and avg_joiner keeps one per replica
func (sum *Sum) closeIfDone(clientId string, res batchlog.Result) error {
	if !res.Complete {
		return nil
	}

	p := sum.getPartial(clientId)
	slog.Info("client complete, sending partial to joiner", "client", clientId, "sum", p.Sum, "n", p.N)
	if err := sum.sendToJoin(clientId, p); err != nil {
		return err
	}

	if err := sum.log.Finish(clientId); err != nil {
		return err
	}
	delete(sum.clientPartials, clientId)
	return nil
}

func (sum *Sum) abortClient(clientId string) error {
	slog.Info("aborting client in sum_q5", "event", "CLIENT_ABORT_PROPAGATED", "client", clientId, "targets", "avg_joiner")
	if err := sum.log.Finish(clientId); err != nil {
		return err
	}

	delete(sum.clientPartials, clientId)
	abortMsg, err := inner.SerializeClientAbort(clientId)
	if err != nil {
		return err
	}

	for j := 1; j <= sum.joinQuantity; j++ {
		key := fmt.Sprintf("%s_%d", sum.joinPrefix, j)
		if err := sum.joinsExchange.SendWithKey(*abortMsg, key); err != nil {
			return err
		}
	}
	return nil
}

// sends final partial of this replica: each replica sends one per client
func (sum *Sum) sendToJoin(clientId string, p *partial) error {
	message, err := inner.SerializeSumQ5Partial(clientId, sum.id, p.Sum, p.N)
	if err != nil {
		return err
	}

	return sum.joinsExchange.SendWithKey(*message, sum.joinKey(clientId))
}

// routing client with hash: join ids go from 1 to joinQuantity so
// each join listens to the key with its own id
func (sum *Sum) joinKey(clientId string) string {
	h := fnv.New32a()
	h.Write([]byte(clientId))
	return fmt.Sprintf("%s_%d", sum.joinPrefix, h.Sum32()%uint32(sum.joinQuantity)+1)
}

func (sum *Sum) getPartial(clientId string) *partial {
	p, ok := sum.clientPartials[clientId]
	if !ok {
		p = &partial{}
		sum.clientPartials[clientId] = p
	}
	return p
}

func (sum *Sum) closeAll() {
	if err := sum.log.Close(); err != nil {
		slog.Error("while closing batchlog", "err", err)
	}
	middlewares := []middleware.Middleware{sum.inputQueue, sum.joinsExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}
