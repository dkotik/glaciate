package tui

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/dkotik/glaciate"
)

type cacheTestRecordSpec struct {
	index                    int64
	rawLength, rawCapacity   int
	dataLength, dataCapacity int
	marker                   byte
}

func cacheTestRecord(spec cacheTestRecordSpec) Record {
	raw := make([]byte, spec.rawLength, spec.rawCapacity)
	data := make([]byte, spec.dataLength, spec.dataCapacity)
	for i := range raw {
		raw[i] = spec.marker
	}
	for i := range data {
		data[i] = spec.marker
	}
	return Record{
		Index: spec.index, Offset: spec.index * glaciate.ShardLength, Raw: raw,
		Shard: glaciate.Shard{Data: data, BatchSerial: uint64(spec.marker)},
	}
}

func TestRecordCacheByteBudget(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		budget int
		record cacheTestRecordSpec
		want   bool
	}{
		{name: "negative budget rejects even an empty record", budget: -1},
		{name: "zero budget rejects even an empty record"},
		{name: "record overhead exceeds budget", budget: 255},
		{name: "record overhead exactly fits", budget: 256, want: true},
		{name: "raw capacity rather than length fits", budget: 320, record: cacheTestRecordSpec{rawLength: 1, rawCapacity: 64}, want: true},
		{name: "raw spare capacity is not free", budget: 319, record: cacheTestRecordSpec{rawLength: 1, rawCapacity: 64}},
		{name: "decoded capacity rather than length fits", budget: 320, record: cacheTestRecordSpec{dataLength: 1, dataCapacity: 64}, want: true},
		{name: "decoded spare capacity is not free", budget: 319, record: cacheTestRecordSpec{dataLength: 1, dataCapacity: 64}},
		{name: "both buffers exactly fit", budget: 640, record: cacheTestRecordSpec{rawLength: 2, rawCapacity: 256, dataLength: 3, dataCapacity: 128}, want: true},
		{name: "both buffers exceed budget by one byte", budget: 639, record: cacheTestRecordSpec{rawLength: 2, rawCapacity: 256, dataLength: 3, dataCapacity: 128}},
		{name: "zero length buffers still retain their capacities", budget: 639, record: cacheTestRecordSpec{rawCapacity: 256, dataCapacity: 128}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cache := newRecordCache(tt.budget)
			record := cacheTestRecord(tt.record)
			cache.put(record)
			got, ok := cache.get(record.Index)
			if ok != tt.want {
				t.Fatalf("get(%d) found = %v, want %v", record.Index, ok, tt.want)
			}
			wantBytes := 0
			if tt.want {
				wantBytes = tt.record.rawCapacity + tt.record.dataCapacity + 256
				if !reflect.DeepEqual(got, record) {
					t.Errorf("cached record = %+v, want %+v", got, record)
				}
			} else if !reflect.DeepEqual(got, Record{}) {
				t.Errorf("cache miss returned %+v, want the zero record", got)
			}
			if cache.bytes != wantBytes || cache.bytes > max(0, tt.budget) {
				t.Errorf("retained bytes = %d, want %d within budget %d", cache.bytes, wantBytes, tt.budget)
			}
		})
	}
}

func TestRecordCacheEviction(t *testing.T) {
	t.Parallel()
	type operation struct {
		kind   string
		record cacheTestRecordSpec
		index  int64
		span   Span
	}
	put := func(index int64, capacity int, marker byte) operation {
		return operation{kind: "put", record: cacheTestRecordSpec{index: index, rawLength: 1, rawCapacity: capacity, marker: marker}}
	}
	tests := []struct {
		name       string
		budget     int
		operations []operation
		want       []cacheTestRecordSpec
	}{
		{
			name: "oldest insertion is evicted", budget: 2 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), put(2, 16, 3)},
			want:       []cacheTestRecordSpec{{index: 1, rawLength: 1, rawCapacity: 16, marker: 2}, {index: 2, rawLength: 1, rawCapacity: 16, marker: 3}},
		},
		{
			name: "get promotes a retained record", budget: 2 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), {kind: "get", index: 0}, put(2, 16, 3)},
			want:       []cacheTestRecordSpec{{index: 0, rawLength: 1, rawCapacity: 16, marker: 1}, {index: 2, rawLength: 1, rawCapacity: 16, marker: 3}},
		},
		{
			name: "a miss does not promote another record", budget: 2 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), {kind: "miss", index: 9}, put(2, 16, 3)},
			want:       []cacheTestRecordSpec{{index: 1, rawLength: 1, rawCapacity: 16, marker: 2}, {index: 2, rawLength: 1, rawCapacity: 16, marker: 3}},
		},
		{
			name: "visible records are promoted", budget: 2 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), {kind: "visible", span: Span{Count: 1}}, put(2, 16, 3)},
			want:       []cacheTestRecordSpec{{index: 0, rawLength: 1, rawCapacity: 16, marker: 1}, {index: 2, rawLength: 1, rawCapacity: 16, marker: 3}},
		},
		{
			name: "replacement updates contents without double charging", budget: 2 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), put(0, 16, 7), put(2, 16, 3)},
			want:       []cacheTestRecordSpec{{index: 0, rawLength: 1, rawCapacity: 16, marker: 7}, {index: 2, rawLength: 1, rawCapacity: 16, marker: 3}},
		},
		{
			name: "one expensive insertion evicts several records", budget: 3 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), put(2, 16, 3), put(3, 500, 4)},
			want:       []cacheTestRecordSpec{{index: 3, rawLength: 1, rawCapacity: 500, marker: 4}},
		},
		{
			name: "oversize insertion preserves unrelated records", budget: 2 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), put(2, 289, 3)},
			want:       []cacheTestRecordSpec{{index: 0, rawLength: 1, rawCapacity: 16, marker: 1}, {index: 1, rawLength: 1, rawCapacity: 16, marker: 2}},
		},
		{
			name: "unretainable replacement cannot leave the old value", budget: 2 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), put(0, 289, 9)},
			want:       []cacheTestRecordSpec{{index: 1, rawLength: 1, rawCapacity: 16, marker: 2}},
		},
		{
			name: "smaller replacement releases its previous capacity", budget: 3 * 272,
			operations: []operation{put(0, 288, 1), put(1, 16, 2), put(0, 16, 7), put(2, 16, 3)},
			want:       []cacheTestRecordSpec{{index: 0, rawLength: 1, rawCapacity: 16, marker: 7}, {index: 1, rawLength: 1, rawCapacity: 16, marker: 2}, {index: 2, rawLength: 1, rawCapacity: 16, marker: 3}},
		},
		{
			name: "larger replacement evicts the least recent other record", budget: 3 * 272,
			operations: []operation{put(0, 16, 1), put(1, 16, 2), put(2, 16, 3), put(1, 288, 9)},
			want:       []cacheTestRecordSpec{{index: 1, rawLength: 1, rawCapacity: 288, marker: 9}, {index: 2, rawLength: 1, rawCapacity: 16, marker: 3}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cache := newRecordCache(tt.budget)
			seen := make(map[int64]bool)
			for _, operation := range tt.operations {
				switch operation.kind {
				case "put":
					cache.put(cacheTestRecord(operation.record))
					seen[operation.record.index] = true
				case "get", "miss":
					_, ok := cache.get(operation.index)
					if ok != (operation.kind == "get") {
						t.Fatalf("%s(%d) found = %v", operation.kind, operation.index, ok)
					}
				case "visible":
					records, missing := cache.visible(operation.span)
					if int64(len(records)) != operation.span.Count || len(missing) != 0 {
						t.Fatalf("visible(%+v) = %v, %v, want only cached records", operation.span, records, missing)
					}
				default:
					t.Fatalf("unknown test operation %q", operation.kind)
				}
				if cache.bytes < 0 || cache.bytes > tt.budget {
					t.Fatalf("retained bytes after %s = %d, outside [0, %d]", operation.kind, cache.bytes, tt.budget)
				}
			}
			want := make(map[int64]Record, len(tt.want))
			wantBytes := 0
			for _, spec := range tt.want {
				want[spec.index] = cacheTestRecord(spec)
				wantBytes += spec.rawCapacity + spec.dataCapacity + 256
			}
			for index := range seen {
				got, ok := cache.get(index)
				record, retained := want[index]
				if ok != retained || !reflect.DeepEqual(got, record) {
					t.Errorf("get(%d) = %+v, %v; want %+v, %v", index, got, ok, record, retained)
				}
			}
			if cache.bytes != wantBytes {
				t.Errorf("retained bytes = %d, want %d", cache.bytes, wantBytes)
			}
		})
	}
}

func TestRecordCacheVisibleRanges(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		span    Span
		cached  []int64
		visible []int64
		missing []Span
	}{
		{name: "empty span", cached: []int64{0, 1}},
		{name: "negative count", span: Span{Start: 3, Count: -1}, cached: []int64{3}},
		{name: "entire span missing", span: Span{Start: 3, Count: 4}, missing: []Span{{Start: 3, Count: 4}}},
		{name: "entire span cached", span: Span{Start: 3, Count: 4}, cached: []int64{3, 4, 5, 6}, visible: []int64{3, 4, 5, 6}},
		{name: "offscreen entries are not visible", span: Span{Start: 3, Count: 2}, cached: []int64{1, 2, 3, 4, 5}, visible: []int64{3, 4}},
		{name: "leading gap", span: Span{Start: 3, Count: 4}, cached: []int64{5, 6}, visible: []int64{5, 6}, missing: []Span{{Start: 3, Count: 2}}},
		{name: "trailing gap", span: Span{Start: 3, Count: 4}, cached: []int64{3, 4}, visible: []int64{3, 4}, missing: []Span{{Start: 5, Count: 2}}},
		{name: "interior gap", span: Span{Start: 3, Count: 4}, cached: []int64{3, 6}, visible: []int64{3, 6}, missing: []Span{{Start: 4, Count: 2}}},
		{name: "separate gaps stay separate", span: Span{Start: 3, Count: 7}, cached: []int64{4, 7, 9}, visible: []int64{4, 7, 9}, missing: []Span{{Start: 3, Count: 1}, {Start: 5, Count: 2}, {Start: 8, Count: 1}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cache := newRecordCache(1_000_000)
			for _, index := range tt.cached {
				cache.put(viewTestRecord(index, 17, uint8(index)))
			}
			records, missing := cache.visible(tt.span)
			if !slices.Equal(missing, tt.missing) {
				t.Errorf("visible(%+v) missing = %v, want %v", tt.span, missing, tt.missing)
			}
			if len(records) != len(tt.visible) {
				t.Fatalf("visible(%+v) contains %d records, want %d", tt.span, len(records), len(tt.visible))
			}
			for _, index := range tt.visible {
				got, ok := records[index]
				if !ok || !reflect.DeepEqual(got, viewTestRecord(index, 17, uint8(index))) {
					t.Errorf("visible record %d missing or changed", index)
				}
			}
			again, missingAgain := cache.visible(tt.span)
			if !reflect.DeepEqual(again, records) || !slices.Equal(missingAgain, missing) {
				t.Error("querying visible records changed cache contents or missing ranges")
			}
		})
	}
}

func TestRecordCachePreservesValidation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		err     error
		warning bool
	}{
		{name: "valid decoded metadata"},
		{name: "validation failure with useful decoded metadata", err: errors.New("retained checksum failure")},
		{name: "independent framing warning", warning: true},
		{name: "validation and framing warning", err: errors.New("retained length failure"), warning: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			record := viewTestRecord(4, 23, 9)
			record.Err, record.FramingWarning = tt.err, tt.warning
			// The cached validation result is authoritative, even if raw bytes disagree.
			record.Raw[rawDataStart] ^= 1
			cache := newRecordCache(1_000_000)
			cache.put(record)
			got, ok := cache.get(4)
			if !ok || !reflect.DeepEqual(got, record) {
				t.Fatal("get did not retain raw bytes, decoded metadata, and validation independently")
			}
			records, missing := cache.visible(Span{Start: 4, Count: 1})
			if len(missing) != 0 || !reflect.DeepEqual(records[4], record) {
				t.Fatal("visible did not retain the original validation result")
			}
		})
	}
}
