package apilab_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/iqhive/iqkvs/dev/apilab"
)

const (
	keys     = 10_000
	keyLen   = 16
	valueLen = 64
)

var sink int

func fixture() *apilab.Fixture { return apilab.NewFixture(keys, keyLen, valueLen) }

// Every prototype must return the same answers, or the comparison is between
// two different behaviours rather than between two shapes.
func TestPrototypesAgree(t *testing.T) {
	f := fixture()
	present, absent := apilab.Key(1, keyLen), apilab.Key(keys+1, keyLen)

	want, ok := f.MissFlag(present)
	if !ok {
		t.Fatal("the fixture is not populated")
	}

	t.Run("miss", func(t *testing.T) {
		if _, ok := f.MissFlag(absent); ok {
			t.Error("MissFlag found an absent key")
		}
		if _, err := f.MissSentinel(absent); !errors.Is(err, apilab.ErrMissSentinel) {
			t.Errorf("MissSentinel gave %v", err)
		}
		if _, err := f.MissWrapped(absent); !errors.Is(err, apilab.ErrMissSentinel) {
			t.Errorf("MissWrapped gave %v", err)
		}
		if v, err := f.MissSentinel(present); err != nil || !bytes.Equal(v, want) {
			t.Errorf("MissSentinel on a present key gave %q, %v", v, err)
		}
	})

	t.Run("read", func(t *testing.T) {
		if v, ok := f.ReadCopy(present); !ok || !bytes.Equal(v, want) {
			t.Errorf("ReadCopy = %q, %v", v, ok)
		}
		if v, ok := f.ReadAppend(present, nil); !ok || !bytes.Equal(v, want) {
			t.Errorf("ReadAppend = %q, %v", v, ok)
		}
		if v, ok := f.ReadString(present); !ok || v != string(want) {
			t.Errorf("ReadString = %q, %v", v, ok)
		}
		var seen []byte
		if ok := f.ReadView(present, func(v []byte) { seen = bytes.Clone(v) }); !ok || !bytes.Equal(seen, want) {
			t.Errorf("ReadView gave %q, %v", seen, ok)
		}
	})

	t.Run("batch", func(t *testing.T) {
		batch := []string{present, absent}
		dst := f.BatchDst(batch, nil)
		if len(dst) != 2 || !dst[0].Found || dst[1].Found {
			t.Errorf("BatchDst = %+v", dst)
		}
		m := f.BatchMap(batch)
		if len(m) != 1 || !bytes.Equal(m[present], want) {
			t.Errorf("BatchMap = %v", m)
		}
		n := 0
		f.BatchCallback(batch, func(string, []byte, bool) { n++ })
		if n != 2 {
			t.Errorf("BatchCallback visited %d of 2", n)
		}
	})

	t.Run("scan", func(t *testing.T) {
		const limit = 50
		var fromSeq []string
		for k := range f.ScanSeq(limit) {
			fromSeq = append(fromSeq, k)
		}

		var fromIter []string
		it := f.NewScanIterator(limit)
		for it.Next() {
			fromIter = append(fromIter, it.Key())
		}
		if err := it.Close(); err != nil {
			t.Fatal(err)
		}

		var fromCallback []string
		f.ScanCallback(limit, func(k string, _ []byte) bool {
			fromCallback = append(fromCallback, k)
			return true
		})

		if len(fromSeq) != limit {
			t.Fatalf("the sequence yielded %d of %d", len(fromSeq), limit)
		}
		for i := range fromSeq {
			if fromSeq[i] != fromIter[i] || fromSeq[i] != fromCallback[i] {
				t.Fatalf("the three shapes enumerate differently at %d: %q, %q, %q",
					i, fromSeq[i], fromIter[i], fromCallback[i])
			}
		}
	})
}

// criterion 17. A miss is the most common outcome in a cache that is not warm, so
// what it allocates decides whether a cold start is a garbage-collection
// event.
func BenchmarkMiss(b *testing.B) {
	f := fixture()
	absent := apilab.Key(keys+1, keyLen)

	b.Run("shape=flag", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration := 0; iteration < b.N; iteration++ {
			if _, ok := f.MissFlag(absent); !ok {
				n++
			}
		}
		sink = n
	})
	b.Run("shape=sentinel", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration2 := 0; iteration2 < b.N; iteration2++ {
			if _, err := f.MissSentinel(absent); err != nil {
				n++
			}
		}
		sink = n
	})
	b.Run("shape=wrapped", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration3 := 0; iteration3 < b.N; iteration3++ {
			if _, err := f.MissWrapped(absent); err != nil {
				n++
			}
		}
		sink = n
	})
}

// criterion 18. What a caller pays for a value they are allowed to keep.
func BenchmarkRead(b *testing.B) {
	f := fixture()
	present := apilab.Key(1, keyLen)

	b.Run("shape=copy", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration4 := 0; iteration4 < b.N; iteration4++ {
			v, _ := f.ReadCopy(present)
			n += len(v)
		}
		sink = n
	})
	b.Run("shape=append", func(b *testing.B) {
		b.ReportAllocs()
		buf := make([]byte, 0, valueLen)
		n := 0
		b.ResetTimer()
		for iteration5 := 0; iteration5 < b.N; iteration5++ {
			buf, _ = f.ReadAppend(present, buf[:0])
			n += len(buf)
		}
		sink = n
	})
	b.Run("shape=string", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration6 := 0; iteration6 < b.N; iteration6++ {
			v, _ := f.ReadString(present)
			n += len(v)
		}
		sink = n
	})
	b.Run("shape=view", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration7 := 0; iteration7 < b.N; iteration7++ {
			f.ReadView(present, func(v []byte) { n += len(v) })
		}
		sink = n
	})
}

// criterion 19. The shape of a batch, measured over the size a batch is used at.
func BenchmarkBatch(b *testing.B) {
	f := fixture()
	batch := make([]string, 100)
	for i := range batch {
		batch[i] = apilab.Key(i, keyLen)
	}

	b.Run("shape=dst", func(b *testing.B) {
		b.ReportAllocs()
		var dst []apilab.BatchResult
		n := 0
		b.ResetTimer()
		for iteration8 := 0; iteration8 < b.N; iteration8++ {
			dst = f.BatchDst(batch, dst)
			n += len(dst)
		}
		sink = n
	})
	b.Run("shape=map", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration9 := 0; iteration9 < b.N; iteration9++ {
			n += len(f.BatchMap(batch))
		}
		sink = n
	})
	b.Run("shape=callback", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration10 := 0; iteration10 < b.N; iteration10++ {
			f.BatchCallback(batch, func(string, []byte, bool) { n++ })
		}
		sink = n
	})
}

// criterion 20. The per-entry cost of an enumeration.
func BenchmarkIteration(b *testing.B) {
	f := fixture()
	const limit = 1000

	b.Run("shape=seq", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration11 := 0; iteration11 < b.N; iteration11++ {
			for range f.ScanSeq(limit) {
				n++
			}
		}
		sink = n
	})
	b.Run("shape=iterator", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration12 := 0; iteration12 < b.N; iteration12++ {
			it := f.NewScanIterator(limit)
			for it.Next() {
				n++
			}
			_ = it.Close()
		}
		sink = n
	})
	b.Run("shape=callback", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration13 := 0; iteration13 < b.N; iteration13++ {
			f.ScanCallback(limit, func(string, []byte) bool { n++; return true })
		}
		sink = n
	})
}

// BenchmarkConstruction separates registration at startup from resolving a URL
// for each store. The two costs have different lifetimes in an application.
//
// The registry arm is what a program pays once at startup. The resolve arm is
// what every construction after it pays, which is a parse and a map lookup.
func BenchmarkConstruction(b *testing.B) {
	ctx := context.Background()

	b.Run("shape=register", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration14 := 0; iteration14 < b.N; iteration14++ {
			n += len(apilab.FillRegistry().Schemes())
		}
		sink = n
	})
	b.Run("shape=resolve", func(b *testing.B) {
		registry := apilab.FillRegistry()
		b.ReportAllocs()
		n := 0
		b.ResetTimer()
		for iteration15 := 0; iteration15 < b.N; iteration15++ {
			store, err := apilab.ResolveThrough(ctx, registry, "scheme0://host:1/path?a=b")
			if err != nil {
				b.Fatal(err)
			}
			if store != nil {
				n++
			}
		}
		sink = n
	})
}
