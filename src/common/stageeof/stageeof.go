// coordinates client eof across replicas
//
// each replica counts the batches and  EOFs it recv and publishes
// that count as a report to every replica

// the client is done when the EOFs of every upstream replica were recv
// and the batches recv by every replica add up to the batches the
// upstream announced in those EOFs
// received by this stage replicas == expected by the upstream replicas

package stageeof

type Report struct {
	Received uint32
	EOFs     uint32
	Expected uint32
}

type Client struct {
	upstream int
	own      Report
	closed   bool
	reports  map[int]Report
}

// starts a client whose EOFs come from upstream replicas
func New(upstream int) Client {
	return Client{upstream: upstream, reports: map[int]Report{}}
}

func (c Client) Report() Report {
	return c.own
}

// counts a processed batch
// if the client is closed every new count has to be published, so
// the other replicas see it
func (c Client) Received() (next Client, publish bool) {
	c.own.Received++
	return c, c.closed
}

// EOF counts an upstream EOF and closes the client,
// the report has to be published
func (c Client) EOF(expected uint32) Client {
	c.closed = true
	c.own.EOFs++
	c.own.Expected += expected
	return c
}

// keeps the last "bigger" report of a replica
// the first report of a client (not closed) closes it,
// so it has to publish its own report
// done is true if the totals close
func (c Client) Merge(replica int, r Report) (next Client, publish bool, done bool) {
	reports := make(map[int]Report, len(c.reports)+1)
	for id, last := range c.reports {
		reports[id] = last
	}
	last, ok := reports[replica]
	if !ok || r.Received >= last.Received && r.EOFs >= last.EOFs {
		reports[replica] = r
	}
	c.reports = reports

	publish = !c.closed
	c.closed = true
	return c, publish, c.totalsClose()
}

func (c Client) totalsClose() bool {
	var total Report
	for _, r := range c.reports {
		total.Received += r.Received
		total.EOFs += r.EOFs
		total.Expected += r.Expected
	}
	return total.EOFs == uint32(c.upstream) && total.Received == total.Expected
}
