package sum

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync"

	"tp-wikimedia/common/messageprotocol/inner"
	"tp-wikimedia/common/middleware"
	"tp-wikimedia/common/shutdown"
	"tp-wikimedia/common/stagesync"
	"tp-wikimedia/common/state"
)

// ControlEOFKey is the key every replica binds its control queue to, so each report reaches all of them
const ControlEOFKey = "eof"

type SumConfig struct {
	Id                 int
	MomHost            string
	MomPort            int
	InputQueue         string
	SumPrefix          string
	JoinQuantity       int
	JoinPrefix         string
	CountWordsQuantity int
}

// partial holds the accumulated word statistics of one client on this replica
type partial struct {
	Sum   int64
	N     int64
	dirty uint32
}

func encodePartial(w *state.Writer, p partial) {
	w.WriteInt64(p.Sum)
	w.WriteInt64(p.N)
}

func decodePartial(r *state.Reader) partial {
	return partial{
		Sum: r.ReadInt64(),
		N:   r.ReadInt64(),
	}
}

type Sum struct {
	id                 int
	joinQuantity       int
	joinPrefix         string
	countWordsQuantity int
	inputQueue         middleware.Middleware
	controlExchange    middleware.Middleware
	joinsExchange      middleware.Middleware
	mu                 sync.Mutex
	tracker            *stagesync.Tracker
	partialsStore      *state.ClientStore[partial]
	aborted            *state.ExpiringSet
	clientPartials     map[string]*partial
}

func NewSum(config SumConfig, inputQueue, controlExchange, joinsExchange middleware.Middleware) *Sum {
	dir := state.ResolveDir("sum_q5", config.Id)
	tracker, err := stagesync.NewPersistent(config.Id, config.CountWordsQuantity, filepath.Join(dir, "tracker"), stagesync.DefaultFlushEvery)
	if err != nil {
		slog.Error("failed to load stagesync state, starting fresh", "err", err)
		tracker = stagesync.New(config.Id, config.CountWordsQuantity)
	}
	partialsStore := state.NewClientStore[partial](filepath.Join(dir, "partials"), encodePartial, decodePartial)
	clientPartials := make(map[string]*partial)
	if loaded, err := partialsStore.LoadAll(); err == nil {
		for cid, snap := range loaded {
			s := snap
			clientPartials[cid] = &s
		}
		if len(clientPartials) > 0 {
			slog.Info("recovered sum_q5 partials from disk", "clients", len(clientPartials))
		}
	}
	aborted, err := state.NewExpiringSet(filepath.Join(dir, "aborted_clients.bin"), state.DefaultEntryTTL)
	if err != nil {
		aborted, _ = state.NewExpiringSet("", state.DefaultEntryTTL)
	}
	return &Sum{
		id:                 config.Id,
		joinQuantity:       config.JoinQuantity,
		joinPrefix:         config.JoinPrefix,
		countWordsQuantity: config.CountWordsQuantity,
		inputQueue:         inputQueue,
		controlExchange:    controlExchange,
		joinsExchange:      joinsExchange,
		tracker:            tracker,
		partialsStore:      partialsStore,
		aborted:            aborted,
		clientPartials:     clientPartials,
	}
}

func (sum *Sum) Run() error {
	defer sum.closeAll()
	defer sum.flushState()
	shutdown.StopConsumingOnSignal(sum.inputQueue)
	shutdown.StopConsumingOnSignal(sum.controlExchange)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := sum.controlExchange.StartConsuming(func(msg middleware.Message, ack, nack func()) {
			sum.handleControlMessage(msg, ack, nack)
		})
		if err != nil {
			slog.Error("While consuming control exchange", "err", err)
		}
	}()

	err := sum.inputQueue.StartConsuming(func(msg middleware.Message, ack, nack func()) {
		sum.handleMessage(msg, ack, nack)
	})

	if stopErr := sum.controlExchange.StopConsuming(); stopErr != nil {
		slog.Error("While stopping control consumer", "err", stopErr)
	}
	wg.Wait()
	return err
}

func (sum *Sum) handleMessage(msg middleware.Message, ack func(), nack func()) {
	if inner.MessageType(&msg) == inner.MsgClientAbort {
		clientId, err := inner.DeserializeClientAbort(&msg)
		if err != nil {
			slog.Error("While deserializing ClientAbort", "err", err)
			ack()
			return
		}
		if err := sum.abortClient(clientId); err != nil {
			slog.Error("While aborting client", "client", clientId, "err", err)
			nack()
			return
		}
		ack()
		return
	}

	clientId, origin, batchSum, n, isEOF, expected, err := inner.DeserializeCountWordsSum(&msg)
	if err != nil {
		slog.Error("While deserializing count words sum", "client", clientId, "err", err)
		ack()
		return
	}
	if sum.aborted != nil && sum.aborted.Has(clientId) {
		ack()
		return
	}
	slog.Debug("batch received", "client", clientId, "origin", origin, "eof", isEOF, "sum", batchSum, "articles", n)

	if isEOF {
		slog.Info("EOF received", "client", clientId, "expected", expected, "origin", origin)
		// each CountWords replica sends its own EOF, so origin deduplicates redeliveries
		res := sum.tracker.RecordUpstreamEOF(clientId, strconv.Itoa(origin), expected)
		err = sum.act(clientId, res)
	} else {
		sum.accumulate(clientId, batchSum, n)
		res := sum.tracker.RecordData(clientId)
		err = sum.act(clientId, res)
	}
	if err != nil {
		slog.Error("While handling count words sum", "client", clientId, "err", err)
		nack()
		return
	}
	ack()
}

func (sum *Sum) handleControlMessage(msg middleware.Message, ack func(), nack func()) {
	clientId, replicaId, received, eofs, expected, err := inner.DeserializeStageEOF(&msg)
	if err != nil {
		slog.Error("While deserializing eof", "client", clientId, "err", err)
		ack()
		return
	}
	slog.Debug("report received", "client", clientId, "origin", replicaId, "received", received, "eofs", eofs, "expected", expected)

	res := sum.tracker.HandleReport(clientId, stagesync.Report{ReplicaID: replicaId, Received: received, Eofs: eofs, Expected: expected})
	if err := sum.act(clientId, res); err != nil {
		slog.Error("While handling control message", "err", err)
		nack()
		return
	}
	ack()
}

// act publishes the report broadcast and, when the tracker closed the client,
// this replica's partial towards its joiner.
func (sum *Sum) act(clientId string, res stagesync.Result) error {
	if res.Broadcast != nil {
		if err := sum.publishReport(clientId, res.Broadcast); err != nil {
			return fmt.Errorf("while sending report: %w", err)
		}
	}
	if !res.Closed {
		return nil
	}

	sum.mu.Lock()
	p := sum.clientPartials[clientId]
	var total, n int64
	if p != nil {
		total, n = p.Sum, p.N
	}
	sum.mu.Unlock()

	slog.Info("client closed, sending partial to joiner", "client", clientId, "sum", total, "n", n)
	if err := sum.sendToJoin(clientId, total, n); err != nil {
		return err
	}

	sum.mu.Lock()
	_ = sum.partialsStore.Drop(clientId)
	delete(sum.clientPartials, clientId)
	sum.mu.Unlock()
	sum.tracker.Finish(clientId)
	return nil
}

func (sum *Sum) abortClient(clientId string) error {
	if sum.aborted != nil && !sum.aborted.Add(clientId) {
		return nil
	}
	slog.Info("aborting client in sum_q5", "client", clientId)
	sum.mu.Lock()
	delete(sum.clientPartials, clientId)
	_ = sum.partialsStore.Drop(clientId)
	sum.mu.Unlock()
	sum.tracker.Drop(clientId)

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

// accumulate adds the pre-aggregated batch of the client
func (sum *Sum) accumulate(clientId string, batchSum, n int64) {
	sum.mu.Lock()
	defer sum.mu.Unlock()

	if sum.tracker.IsFinished(clientId) {
		slog.Warn("Data for an already finished client", "client", clientId)
		return
	}
	p, ok := sum.clientPartials[clientId]
	if !ok {
		p = &partial{}
		sum.clientPartials[clientId] = p
	}
	p.Sum += batchSum
	p.N += n
	p.dirty++
	if p.dirty >= stagesync.DefaultFlushEvery {
		_ = sum.partialsStore.Save(clientId, *p)
		p.dirty = 0
	}
}

func (sum *Sum) flushState() {
	sum.mu.Lock()
	for cid, p := range sum.clientPartials {
		if p.dirty == 0 {
			continue
		}
		if err := sum.partialsStore.Save(cid, *p); err != nil {
			slog.Error("while saving sum_q5 partial", "client", cid, "err", err)
		}
		p.dirty = 0
	}
	sum.mu.Unlock()
	if err := sum.tracker.Flush(); err != nil {
		slog.Error("while flushing tracker state", "err", err)
	}
}

func (sum *Sum) publishReport(clientId string, r *stagesync.Report) error {
	message, err := inner.SerializeStageEOF(clientId, r.ReplicaID, r.Received, r.Eofs, r.Expected)
	if err != nil {
		return err
	}

	return sum.controlExchange.SendWithKey(*message, ControlEOFKey)
}

// sends final partial of this replica: each replica sends one per client
func (sum *Sum) sendToJoin(clientId string, total, n int64) error {
	message, err := inner.SerializeSumQ5Partial(clientId, sum.id, total, n)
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

func (sum *Sum) closeAll() {
	middlewares := []middleware.Middleware{sum.inputQueue, sum.controlExchange, sum.joinsExchange}

	for _, m := range middlewares {
		err := m.Close()
		if err != nil {
			slog.Error("Closing sum middleware", "err", err)
		}
	}
}
