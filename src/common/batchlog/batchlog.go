// commit log of a stateful node
// for each client it saves every batch k together with its effect in a
// single record before the node acks, drops repeated k, tells when the
// client is complete (every origin sent its count) and replays everything after a restart
package batchlog

import (
	"fmt"
	"path/filepath"
	"sync"

	"tp-wikimedia/common/appendlog"
	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/state"
)

const finishedFile = "finished.bin"

type Result struct {
	Duplicate bool
	Complete  bool
}

type clientState struct {
	seen       *IntervalSet
	sent       *IntervalSet      // result already published
	sentCounts map[string]uint32 // origin -> batches with data it sent
	// not saved in the snapshot
	logBytes      int // written to the log since the last snapshot
	snapshotBytes int // node state in the last snapshot
}

type baseLog struct {
	mu             sync.Mutex
	upstreams      int
	replicas       int
	records        *appendlog.Log
	snapshots      *state.ClientStore[snapshot]
	finished       *state.ExpiringSet
	clients        map[string]*clientState
	onePerUpstream bool // completes with one batch per upstream
}

// log of a node that publishes one result per batch
type Log struct{ *baseLog }

// replays the log
func Open(dir string, upstreams, replicas int, apply func(client string, effect []byte)) (*Log, error) {
	c, err := openBaseLog(dir, upstreams, replicas, nil, apply)
	if err != nil {
		return nil, err
	}
	return &Log{c}, nil
}

// log of a node whose upstreams send a single batch per client, with k the
// upstream id: the client is complete once every upstream sent its batch,
// without sent counts
func OpenOnePerUpstream(dir string, upstreams int, apply func(client string, effect []byte)) (*Log, error) {
	c, err := openBaseLog(dir, upstreams, 1, nil, apply)
	if err != nil {
		return nil, err
	}
	c.onePerUpstream = true
	return &Log{c}, nil
}

// empty log on dir, with the finished clients it had
func newBaseLog(dir string, upstreams, replicas int) (*baseLog, error) {
	finished, err := state.NewExpiringSet(filepath.Join(dir, finishedFile), state.DefaultEntryTTL)
	if err != nil {
		return nil, err
	}

	return &baseLog{
		upstreams: upstreams,
		replicas:  replicas,
		records:   appendlog.New(dir),
		snapshots: state.NewClientStore(dir, encodeSnapshot, decodeSnapshot),
		finished:  finished,
		clients:   make(map[string]*clientState),
	}, nil
}

func (log *baseLog) Batch(client string, k uint32, effect []byte) (Result, error) {
	return log.save(client, batchRec{k: k, effect: effect})
}

// saves that origin(parser) sent n batches
func (log *baseLog) SentCount(client, origin string, n uint32) (Result, error) {
	return log.save(client, sentCountRec{origin: origin, n: n})
}

// whether Finish was called for client (until its tombstone expires)
func (log *baseLog) Finished(client string) bool {
	log.mu.Lock()
	defer log.mu.Unlock()

	return log.finished.Has(client)
}

// whether every origin sent its count and all of the batches arrived.
// false for a finished client or one with nothing saved
func (log *baseLog) Complete(client string) bool {
	log.mu.Lock()
	defer log.mu.Unlock()

	c, ok := log.clients[client]
	if !ok || log.finished.Has(client) {
		return false
	}
	return log.result(c, false).Complete
}

// writes rec unless the client is finished or already has it
func (log *baseLog) save(client string, rec record) (Result, error) {
	log.mu.Lock()
	defer log.mu.Unlock()

	if log.finished.Has(client) {
		return Result{Duplicate: true}, nil
	}
	c := log.client(client)

	if rec.in(c) {
		return log.result(c, true), nil
	}

	if err := log.write(client, c, rec); err != nil {
		return Result{}, err
	}
	return log.result(c, false), nil
}

// appends rec to the log of client and marks it in c only once it is on
// disk: if append fails -> returns error and c is unchanged. holds mu
func (log *baseLog) write(client string, c *clientState, rec record) error {
	w := binio.NewWriter()
	rec.encode(w)
	if err := log.records.Append(client, w.Bytes()); err != nil {
		return err
	}
	rec.markIn(c)
	c.logBytes += len(w.Bytes())
	return nil
}

// publish the result as one message per batch: SendPending
// calls send(k, effect) for every saved batch of client, skipping the already sent.
// once sends finished, it records k as sent
func (log *Log) SendPending(client string, send func(k uint32, effect []byte) error) error {
	log.mu.Lock()
	defer log.mu.Unlock()

	if log.finished.Has(client) {
		return nil
	}
	c := log.client(client)

	return log.records.ForEach(client, func(data []byte) error {
		rec, err := decodeRecord(data)
		if err != nil {
			return err
		}
		batch, ok := rec.(batchRec)
		if !ok {
			return nil
		}
		sent := sentRec{k: batch.k}
		if sent.in(c) {
			return nil
		}
		if err := send(batch.k, batch.effect); err != nil {
			return err
		}
		return log.write(client, c, sent)
	})
}

// deletes client once its result was published (and confirmed) or clientAbort
// client added to finished: if log isnt dropped, Open drops it
// if the tombstone cannot be saved -> return err
func (log *baseLog) Finish(client string) error {
	log.mu.Lock()
	defer log.mu.Unlock()

	if err := log.finished.AddPersisted(client); err != nil {
		return fmt.Errorf("saving tombstone of client %s: %w", client, err)
	}

	delete(log.clients, client)
	return log.drop(client)
}

// deletes the log and the snapshot of client
func (log *baseLog) drop(client string) error {
	if err := log.records.Drop(client); err != nil {
		return err
	}
	return log.snapshots.Drop(client)
}

// releases the open files
func (log *baseLog) Close() error {
	return log.records.Close()
}

func (log *baseLog) client(client string) *clientState {
	c, ok := log.clients[client]

	if !ok {
		c = &clientState{
			seen:       NewIntervalSet(log.replicas),
			sent:       NewIntervalSet(log.replicas),
			sentCounts: make(map[string]uint32),
		}
		log.clients[client] = c
	}
	return c
}

func (log *baseLog) result(c *clientState, duplicate bool) Result {
	if log.onePerUpstream {
		return Result{Duplicate: duplicate, Complete: c.seen.Count() == uint32(log.upstreams)}
	}
	var expected uint32

	for _, n := range c.sentCounts {
		expected += n
	}
	complete := len(c.sentCounts) == log.upstreams && c.seen.Count() == expected
	return Result{Duplicate: duplicate, Complete: complete}
}

// applies a record of the log to c after a restart
// a batch also goes to apply, unless it is already in the snapshot
func (c *clientState) replay(client string, data []byte, apply func(string, []byte)) error {
	rec, err := decodeRecord(data)
	if err != nil {
		return err
	}
	if rec.in(c) {
		return nil
	}
	rec.markIn(c)
	if batch, ok := rec.(batchRec); ok {
		apply(client, batch.effect)
	}
	return nil
}
