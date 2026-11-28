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
	"tp-wikimedia/common/clientstate"
	"tp-wikimedia/common/state"
)

// byte type record
const (
	// applied batch: B + batch number + effect
	batchRecord byte = 'B'
	// origin sent n batches: C + origin + n
	sentCountRecord byte = 'C'
	// result of batch k published and confirmed: S + batch number
	sentRecord byte = 'S'
)

// finished keeps the finished clients for state.DefaultEntryTTL
const finishedFile = "finished.bin"

type Result struct {
	Duplicate bool
	Complete  bool
}

type clientState struct {
	seen      *clientstate.IntervalSet
	sent      *clientstate.IntervalSet // k whose result was already published
	sentCounts map[string]uint32       // origin -> batches with data it sent
}

type Log struct {
	mu        sync.Mutex
	upstreams int
	replicas  int
	records   *appendlog.Log
	finished  *state.ExpiringSet
	clients   map[string]*clientState
}

// replays the log, calling apply with every saved effect in the order
// it was saved
func Open(dir string, upstreams, replicas int, apply func(client string, effect []byte)) (*Log, error) {
	finished, err := state.NewExpiringSet(filepath.Join(dir, finishedFile), state.DefaultEntryTTL)

	if err != nil {
		return nil, err
	}

	log := &Log{upstreams: upstreams, replicas: replicas, records: appendlog.New(dir), finished: finished, clients: make(map[string]*clientState)}
	clients, err := log.records.Clients()

	if err != nil {
		return nil, err
	}

	for _, client := range clients {
		if finished.Has(client) {
			// died between the finishing and dropping the log in Finish
			if err := log.records.Drop(client); err != nil {
				return nil, fmt.Errorf("dropping finished client %s: %w", client, err)
			}
			continue
		}

		c := log.client(client)
		err := log.records.ForEach(client, func(record []byte) error {
			return c.replay(client, record, apply)
		})

		if err != nil {
			return nil, fmt.Errorf("replaying client %s: %w", client, err)
		}
	}
	return log, nil
}

// saves batch k of client with its effect
func (log *Log) Batch(client string, k uint32, effect []byte) (Result, error) {
	if k == 0 {
		return Result{}, fmt.Errorf("batch of client %s without k: it cannot be deduplicated", client)
	}
	w := binio.NewWriter()
	w.WriteByte(batchRecord)
	w.WriteUint32(k)
	w.WriteBytes(effect)

	return log.save(client, w.Bytes(),
		func(c *clientState) bool { return c.hasBatch(k) },
		func(c *clientState) { c.markBatch(k) })
}

// saves that origin sent n batches
func (log *Log) SentCount(client, origin string, n uint32) (Result, error) {
	w := binio.NewWriter()
	w.WriteByte(sentCountRecord)
	w.WriteString(origin)
	w.WriteUint32(n)

	return log.save(client, w.Bytes(),
		func(c *clientState) bool { return c.hasSentCount(origin) },
		func(c *clientState) { c.markSentCount(origin, n) })
}

// appends record unless the client is finished or duplicate
// marks only after the record is on disk: if append fails -> returns error
func (log *Log) save(client string, record []byte, saved func(*clientState) bool, mark func(*clientState)) (Result, error) {
	log.mu.Lock()
	defer log.mu.Unlock()

	if log.finished.Has(client) {
		return Result{Duplicate: true}, nil
	}
	c := log.client(client)

	if saved(c) {
		return log.result(c, true), nil
	}

	if err := log.records.Append(client, record); err != nil {
		return Result{}, err
	}
	mark(c)
	return log.result(c, false), nil
}

// publishing the result is not atomic (one message per batch): SendPending
// calls send(k, effect) for every saved batch of client, in the order they
// were saved, skipping the k already sent. once send returns nil (published
// and confirmed) it records k as sent, so after a crash only the message in
// flight goes out again. it stops at the first error
func (log *Log) SendPending(client string, send func(k uint32, effect []byte) error) error {
	log.mu.Lock()
	defer log.mu.Unlock()

	if log.finished.Has(client) {
		return nil
	}
	c := log.client(client)

	return log.records.ForEach(client, func(record []byte) error {
		r := binio.NewReader(record)
		if r.ReadByte() != batchRecord {
			return nil
		}
		k, effect, err := readBatch(r)
		if err != nil {
			return err
		}
		if c.sent.Contains(k) {
			return nil
		}
		if err := send(k, effect); err != nil {
			return err
		}
		w := binio.NewWriter()
		w.WriteByte(sentRecord)
		w.WriteUint32(k)
		if err := log.records.Append(client, w.Bytes()); err != nil {
			return err
		}
		c.sent.Add(k)
		return nil
	})
}

// deletes client once its result was published (and confirmed) or client abort
// client added to finished: if log isnt dropped, Open drops it
// if the tombstone cannot be saved -> return err
func (log *Log) Finish(client string) error {
	log.mu.Lock()
	defer log.mu.Unlock()

	if err := log.finished.AddPersisted(client); err != nil {
		return fmt.Errorf("saving tombstone of client %s: %w", client, err)
	}

	delete(log.clients, client)
	return log.records.Drop(client)
}

// releases the open files
func (log *Log) Close() error {
	return log.records.Close()
}

func (log *Log) client(client string) *clientState {
	c, ok := log.clients[client]

	if !ok {
		c = &clientState{
			seen:      clientstate.NewIntervalSet(log.replicas),
			sent:      clientstate.NewIntervalSet(log.replicas),
			sentCounts: make(map[string]uint32),
		}
		log.clients[client] = c
	}
	return c
}

func (log *Log) result(c *clientState, duplicate bool) Result {
	var expected uint32

	for _, n := range c.sentCounts {
		expected += n
	}
	complete := len(c.sentCounts) == log.upstreams && c.seen.Count() == expected
	return Result{Duplicate: duplicate, Complete: complete}
}

func (c *clientState) hasBatch(k uint32) bool {
	return c.seen.Contains(k)
}

func (c *clientState) markBatch(k uint32) {
	c.seen.Add(k)
}

func (c *clientState) hasSentCount(origin string) bool {
	_, ok := c.sentCounts[origin]
	return ok
}

func (c *clientState) markSentCount(origin string, n uint32) {
	c.sentCounts[origin] = n
}

func (c *clientState) replay(client string, record []byte, apply func(string, []byte)) error {
	r := binio.NewReader(record)

	switch recordType := r.ReadByte(); recordType {

	case batchRecord:
		k, effect, err := readBatch(r)

		if err != nil {
			return err
		}

		c.markBatch(k)
		apply(client, effect)

	case sentCountRecord:
		origin := r.ReadString()
		n := r.ReadUint32()

		if r.Err() != nil {
			return r.Err()
		}

		c.markSentCount(origin, n)

	case sentRecord:
		k := r.ReadUint32()

		if r.Err() != nil {
			return r.Err()
		}

		c.sent.Add(k)

	default:
		return fmt.Errorf("unknown record type %q", recordType)
	}

	return nil
}

// reads the rest of a batch record, after its type byte
func readBatch(r *binio.Reader) (uint32, []byte, error) {
	k := r.ReadUint32()
	effect := r.ReadBytes()
	return k, effect, r.Err()
}
