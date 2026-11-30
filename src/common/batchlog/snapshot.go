package batchlog

import (
	"fmt"

	"tp-wikimedia/common/binio"
	"tp-wikimedia/common/clientstate"
)

func (c *clientState) encode(w *binio.Writer) {
	c.seen.Encode(w)
	c.sent.Encode(w)
	w.WriteMapStringUint32(c.sentCounts)
}

func decodeClientState(r *binio.Reader) clientState {
	return clientState{
		seen:       clientstate.DecodeIntervalSet(r),
		sent:       clientstate.DecodeIntervalSet(r),
		sentCounts: r.ReadMapStringUint32(),
	}
}

// log of a node with an accumulated state: it can snapshot it
type SnapshotLog struct{ *baseLog }

// client snapshot: what batchlog knows + nodes state
type snapshot struct {
	client    clientState
	nodeState []byte
}

func OpenWithSnapshots(dir string, upstreams, replicas int, restore func(client string, state []byte), apply func(client string, effect []byte)) (*SnapshotLog, error) {
	c, err := openBaseLog(dir, upstreams, replicas, restore, apply)
	if err != nil {
		return nil, err
	}
	return &SnapshotLog{c}, nil
}

// loads every client on dir: its snapshot (needs restore) and then its log
func openBaseLog(dir string, upstreams, replicas int, restore func(client string, state []byte), apply func(client string, effect []byte)) (*baseLog, error) {
	log, err := newBaseLog(dir, upstreams, replicas)
	if err != nil {
		return nil, err
	}

	snapshots, clients, err := log.onDisk()
	if err != nil {
		return nil, err
	}

	for _, client := range clients {
		if err := log.recover(client, snapshots, restore, apply); err != nil {
			return nil, err
		}
	}
	return log, nil
}

// the snapshots on disk and every client with a snapshot or a log
func (log *baseLog) onDisk() (map[string]snapshot, []string, error) {
	snapshots, err := log.snapshots.LoadAll()
	if err != nil {
		return nil, nil, err
	}

	withLog, err := log.records.Clients()
	if err != nil {
		return nil, nil, err
	}
	return snapshots, clientsOf(snapshots, withLog), nil
}

// rebuilds client after a restart: its snapshot if it has one, then its log
// a finished client is dropped instead
func (log *baseLog) recover(client string, snapshots map[string]snapshot, restore func(string, []byte), apply func(string, []byte)) error {
	if log.finished.Has(client) {
		// had died between the finishing and dropping the log in Finish
		if err := log.drop(client); err != nil {
			return fmt.Errorf("dropping finished client %s: %w", client, err)
		}
		return nil
	}

	c := log.client(client)
	if snap, ok := snapshots[client]; ok {
		if restore == nil {
			return fmt.Errorf("client %s has a snapshot but the node cannot restore it", client)
		}
		*c = snap.client
		c.snapshotBytes = len(snap.nodeState)
		restore(client, snap.nodeState)
	}

	err := log.records.ForEach(client, func(data []byte) error {
		c.logBytes += len(data)
		return c.replay(client, data, apply)
	})
	if err != nil {
		return fmt.Errorf("replaying client %s: %w", client, err)
	}
	return nil
}

// every client with a snapshot or a log
func clientsOf(snapshots map[string]snapshot, withLog []string) []string {
	clients := make([]string, 0, len(snapshots)+len(withLog))
	for client := range snapshots {
		clients = append(clients, client)
	}
	for _, client := range withLog {
		if _, ok := snapshots[client]; !ok {
			clients = append(clients, client)
		}
	}
	return clients
}

// saves state of client of node + the seen k, sent k and sent counts
// in snapshot and then deletes the log of client
// call between messages, after applying the last batch
func (log *SnapshotLog) Snapshot(client string, state []byte) error {
	log.mu.Lock()
	defer log.mu.Unlock()

	if log.finished.Has(client) {
		return nil
	}

	c := log.client(client)
	if err := log.snapshots.Save(client, snapshot{client: *c, nodeState: state}); err != nil {
		return err
	}
	if err := log.records.Drop(client); err != nil {
		return err
	}
	c.logBytes, c.snapshotBytes = 0, len(state)
	return nil
}

// when to shanpshot: its log since the last one passed minLog
// and twice the last snapshot
func (log *SnapshotLog) NeedsSnapshot(client string, minLog int) bool {
	log.mu.Lock()
	defer log.mu.Unlock()

	c, ok := log.clients[client]
	return ok && c.logBytes >= minLog && c.logBytes >= 2*c.snapshotBytes
}

func encodeSnapshot(w *binio.Writer, s snapshot) {
	s.client.encode(w)
	w.WriteBytes(s.nodeState)
}

func decodeSnapshot(r *binio.Reader) snapshot {
	return snapshot{client: decodeClientState(r), nodeState: r.ReadBytes()}
}
