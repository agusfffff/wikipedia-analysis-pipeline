package main

import (
	"os"
	"strconv"
	"testing"
)

// Configured by env vars so `go test -bench` keeps its own flags:
// BENCH_DATASET (parquet path), BENCH_N, BENCH_BATCH, BENCH_ABSTRACT, BENCH_SECTIONS.
func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

func benchBatches(tb testing.TB) [][]routed {
	tb.Helper()
	arts, err := loadArticles(os.Getenv("BENCH_DATASET"), envInt("BENCH_N", 5000),
		envInt("BENCH_ABSTRACT", 800), envInt("BENCH_SECTIONS", 4000))
	if err != nil {
		tb.Fatal(err)
	}
	return batches(route(arts), envInt("BENCH_BATCH", 100))
}

var strategies = []struct {
	name    string
	produce func(string, []routed) []outMsg
	decoder func(dest string) projection
}{
	{"shared", produceShared, func(string) projection { return full }},
	{"projected", produceProjected, func(d string) projection { return projections[d] }},
}

// BenchmarkProduce measures the parser side: one op = the whole dataset.
func BenchmarkProduce(b *testing.B) {
	bs := benchBatches(b)
	for _, s := range strategies {
		b.Run(s.name, func(b *testing.B) {
			published, delivered := 0, 0
			for _, batch := range bs {
				for _, m := range s.produce("client", batch) {
					published += len(m.body)
					delivered += len(m.body) * len(m.receivers)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for _, batch := range bs {
					_ = s.produce("client", batch)
				}
			}
			b.ReportMetric(float64(published)/1e6, "publishedMB")
			b.ReportMetric(float64(delivered)/1e6, "deliveredMB")
		})
	}
}

// BenchmarkConsume measures each consumer decoding everything the broker delivers to it.
func BenchmarkConsume(b *testing.B) {
	bs := benchBatches(b)
	for _, s := range strategies {
		inbox := map[string][][]byte{}
		for _, batch := range bs {
			for _, m := range s.produce("client", batch) {
				for _, d := range m.receivers {
					inbox[d] = append(inbox[d], m.body)
				}
			}
		}
		for _, d := range destinations {
			b.Run(s.name+"/"+d, func(b *testing.B) {
				p := s.decoder(d)
				bytes := 0
				for _, body := range inbox[d] {
					bytes += len(body)
				}
				b.SetBytes(int64(bytes))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					for _, body := range inbox[d] {
						if _, _, _, err := decodeBatch(p, body); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	}
}

// TestSameArticlesReachEachDestination checks both strategies deliver the same
// articles, with the fields each destination needs intact.
func TestSameArticlesReachEachDestination(t *testing.T) {
	bs := batches(route(synthetic(2000, 300, 600, 7)), 50)
	got := map[string]map[string][]string{} // strategy -> dest -> "url|date|abstract|name|image"
	for _, s := range strategies {
		got[s.name] = map[string][]string{}
		for _, batch := range bs {
			for _, m := range s.produce("c1", batch) {
				for _, d := range m.receivers {
					clientID, arts, isEOF, err := decodeBatch(s.decoder(d), m.body)
					if err != nil || clientID != "c1" || isEOF {
						t.Fatalf("%s/%s: client=%q eof=%v err=%v", s.name, d, clientID, isEOF, err)
					}
					for _, a := range arts {
						var key string
						switch d {
						case destQ1:
							key = a.URL + "|" + a.DateModified
						case destAbstract:
							key = a.URL + "|" + a.Language + "|" + a.DateModified + "|" + a.Abstract
						case destBio:
							key = a.URL + "|" + a.Name + "|" + a.ImageURL
						}
						got[s.name][d] = append(got[s.name][d], key)
					}
				}
			}
		}
	}
	for _, d := range destinations {
		shared, projected := got["shared"][d], got["projected"][d]
		if len(shared) == 0 {
			t.Fatalf("%s: no articles routed, synthetic mix is off", d)
		}
		count := map[string]int{}
		for _, k := range shared {
			count[k]++
		}
		for _, k := range projected {
			count[k]--
		}
		for k, c := range count {
			if c != 0 {
				t.Fatalf("%s: article %q differs between strategies (%d)", d, k[:min(len(k), 60)], c)
			}
		}
	}
}
