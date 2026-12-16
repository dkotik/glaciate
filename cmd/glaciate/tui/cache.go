package tui

import "container/list"

// The budget includes both retained raw records and EachShard's decoded buffers.
// It fits the largest supported viewport, independently of source size.
const cacheBudget = 64 << 20

type cacheEntry struct {
	record Record
	bytes  int
}

type recordCache struct {
	entries map[int64]*list.Element
	order   list.List
	bytes   int
	budget  int
}

func newRecordCache(budget int) recordCache {
	return recordCache{entries: make(map[int64]*list.Element), budget: max(0, budget)}
}

func (c *recordCache) get(index int64) (Record, bool) {
	element, ok := c.entries[index]
	if !ok {
		return Record{}, false
	}
	c.order.MoveToFront(element)
	return element.Value.(cacheEntry).record, true
}

func (c *recordCache) put(record Record) {
	if previous, ok := c.entries[record.Index]; ok {
		c.remove(previous)
	}
	cost := cap(record.Raw) + cap(record.Shard.Data) + 256
	if cost > c.budget {
		return
	}
	for c.bytes+cost > c.budget {
		c.remove(c.order.Back())
	}
	element := c.order.PushFront(cacheEntry{record: record, bytes: cost})
	c.entries[record.Index] = element
	c.bytes += cost
}

func (c *recordCache) remove(element *list.Element) {
	entry := element.Value.(cacheEntry)
	delete(c.entries, entry.record.Index)
	c.bytes -= entry.bytes
	c.order.Remove(element)
}

func (c *recordCache) visible(span Span) (map[int64]Record, []Span) {
	records := make(map[int64]Record)
	var missing []Span
	for i := int64(0); i < span.Count; i++ {
		index := span.Start + i
		if record, ok := c.get(index); ok {
			records[index] = record
			continue
		}
		if len(missing) > 0 && missing[len(missing)-1].Start+missing[len(missing)-1].Count == index {
			missing[len(missing)-1].Count++
		} else {
			missing = append(missing, Span{Start: index, Count: 1})
		}
	}
	return records, missing
}
