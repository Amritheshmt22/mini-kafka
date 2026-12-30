package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func tempDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return dir
}

func TestAppendAndFetch(t *testing.T) {
	p, err := OpenPartition(tempDir(t), 1<<20)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer p.close()

	for i := 0; i < 5; i++ {
		off, err := p.Append([]byte("k"), []byte{byte('a' + i)}, time.Now().UnixMilli())
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if off != int64(i) {
			t.Fatalf("offset %d, want %d", off, i)
		}
	}
	records, err := p.Fetch(0, 1<<20)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) != 5 {
		t.Fatalf("got %d records, want 5", len(records))
	}
	for i, r := range records {
		if r.Offset != int64(i) {
			t.Errorf("record %d has offset %d", i, r.Offset)
		}
		if string(r.Value) != string(rune('a'+i)) {
			t.Errorf("record %d value = %q", i, r.Value)
		}
	}
}

func TestFetchFromMiddle(t *testing.T) {
	p, _ := OpenPartition(tempDir(t), 1<<20)
	defer p.close()
	for i := 0; i < 20; i++ {
		p.Append(nil, []byte{byte(i)}, time.Now().UnixMilli())
	}
	records, err := p.Fetch(12, 1<<20)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) != 8 {
		t.Fatalf("got %d records from offset 12, want 8", len(records))
	}
	if records[0].Offset != 12 {
		t.Errorf("first offset = %d, want 12", records[0].Offset)
	}
}

func TestFetchRespectsMaxBytes(t *testing.T) {
	p, _ := OpenPartition(tempDir(t), 1<<20)
	defer p.close()
	value := make([]byte, 100)
	for i := 0; i < 50; i++ {
		p.Append(nil, value, time.Now().UnixMilli())
	}
	records, err := p.Fetch(0, 350)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("fetch returned nothing")
	}
	if len(records) >= 50 {
		t.Errorf("got %d records for a 350 byte limit, the limit was ignored", len(records))
	}
}

func TestRecoveryAfterReopen(t *testing.T) {
	dir := tempDir(t)
	p, _ := OpenPartition(dir, 1<<20)
	for i := 0; i < 10; i++ {
		p.Append([]byte("k"), []byte("value"), time.Now().UnixMilli())
	}
	if err := p.close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	again, err := OpenPartition(dir, 1<<20)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer again.close()
	if got := again.NextOffset(); got != 10 {
		t.Errorf("next offset after reopen = %d, want 10", got)
	}
	off, err := again.Append(nil, []byte("after restart"), time.Now().UnixMilli())
	if err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if off != 10 {
		t.Errorf("offset after reopen = %d, want 10", off)
	}
}

// A torn write at the end of a segment is what a crash mid-append leaves
// behind. The log must drop it and keep every record before it.
func TestRecoveryTruncatesTornWrite(t *testing.T) {
	dir := tempDir(t)
	p, _ := OpenPartition(dir, 1<<20)
	for i := 0; i < 4; i++ {
		p.Append(nil, []byte("intact"), time.Now().UnixMilli())
	}
	p.close()

	files, _ := filepath.Glob(filepath.Join(dir, "*"+segmentSuffix))
	if len(files) != 1 {
		t.Fatalf("expected one segment file, got %d", len(files))
	}
	f, err := os.OpenFile(files[0], os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open segment: %v", err)
	}
	// Half a record header and a garbage body: exactly what a crash leaves.
	f.Write([]byte{0xde, 0xad, 0xbe, 0xef, 0x00, 0x01, 0x02})
	f.Close()

	again, err := OpenPartition(dir, 1<<20)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer again.close()
	if got := again.NextOffset(); got != 4 {
		t.Errorf("next offset = %d, want 4: the torn record should have been dropped", got)
	}
	records, err := again.Fetch(0, 1<<20)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) != 4 {
		t.Errorf("got %d records, want the 4 intact ones", len(records))
	}
}

func TestSegmentRolloverAndFetchAcrossSegments(t *testing.T) {
	dir := tempDir(t)
	p, _ := OpenPartition(dir, 200) // tiny segments, so every few records roll over
	defer p.close()
	for i := 0; i < 40; i++ {
		if _, err := p.Append(nil, []byte("0123456789"), time.Now().UnixMilli()); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if len(p.segments) < 2 {
		t.Fatalf("expected the log to roll over into several segments, got %d", len(p.segments))
	}
	records, err := p.Fetch(0, 1<<20)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) != 40 {
		t.Fatalf("got %d records across segments, want 40", len(records))
	}
	for i, r := range records {
		if r.Offset != int64(i) {
			t.Fatalf("record %d has offset %d", i, r.Offset)
		}
	}
}

func TestIndexLookupFindsMiddleOffset(t *testing.T) {
	p, _ := OpenPartition(tempDir(t), 1<<20)
	defer p.close()
	for i := 0; i < 50; i++ {
		p.Append(nil, []byte("v"), time.Now().UnixMilli())
	}
	records, err := p.Fetch(37, 1<<20)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) == 0 || records[0].Offset != 37 {
		t.Fatalf("fetch from 37 started at %v", records)
	}
}

func TestFetchOutOfRange(t *testing.T) {
	p, _ := OpenPartition(tempDir(t), 1<<20)
	defer p.close()
	p.Append(nil, []byte("x"), time.Now().UnixMilli())
	if _, err := p.Fetch(5, 1<<20); err == nil {
		t.Error("fetching an offset that does not exist yet was allowed")
	}
}

func TestRetainDeletesOldSegments(t *testing.T) {
	dir := tempDir(t)
	p, _ := OpenPartition(dir, 120)
	defer p.close()
	old := time.Now().Add(-time.Hour).UnixMilli()
	for i := 0; i < 10; i++ {
		p.Append(nil, []byte("old-data"), old)
	}
	for i := 0; i < 10; i++ {
		p.Append(nil, []byte("new-data"), time.Now().UnixMilli())
	}
	before := len(p.segments)
	deleted, err := p.Retain(time.Now().Add(-time.Minute).UnixMilli())
	if err != nil {
		t.Fatalf("retain: %v", err)
	}
	if deleted == 0 {
		t.Fatalf("no segments were deleted out of %d", before)
	}
	if len(p.segments) >= before {
		t.Errorf("segment count did not shrink: %d -> %d", before, len(p.segments))
	}
	records, err := p.Fetch(p.firstOffset(), 1<<20)
	if err != nil {
		t.Fatalf("fetch after retain: %v", err)
	}
	// Retention works on whole segments, so the segment that straddles the
	// boundary keeps the old records it holds. What must not happen is the old
	// records surviving in bulk.
	oldLeft := 0
	for _, r := range records {
		if string(r.Value) == "old-data" {
			oldLeft++
		}
	}
	if oldLeft > 4 {
		t.Errorf("%d old records survived retention; whole old segments should have gone", oldLeft)
	}
	if len(records) == 0 {
		t.Error("retention deleted everything, including the live records")
	}
}

// Fetching in a loop must hand back every record exactly once, including
// across a segment boundary. An earlier version skipped the tail of a segment
// whenever the byte budget ran out before the segment did, which silently lost
// records: a 20,000 record log returned 12,174 of them.
func TestFetchLoopReadsEveryRecordOnce(t *testing.T) {
	p, _ := OpenPartition(tempDir(t), 64*1024)
	defer p.close()
	payload := []byte("a payload that is long enough to matter")
	const total = 5000
	for i := 0; i < total; i++ {
		if _, err := p.Append(nil, payload, time.Now().UnixMilli()); err != nil {
			t.Fatalf("append: %v", err)
		}
	}
	if len(p.segments) < 3 {
		t.Fatalf("expected several segments, got %d", len(p.segments))
	}
	var offset int64
	seen := 0
	for calls := 0; ; calls++ {
		if calls > total {
			t.Fatal("fetch loop did not terminate")
		}
		records, err := p.Fetch(offset, 32*1024)
		if err != nil {
			t.Fatalf("fetch at %d: %v", offset, err)
		}
		if len(records) == 0 {
			break
		}
		for _, r := range records {
			if r.Offset != offset {
				t.Fatalf("got offset %d, expected %d: records were skipped", r.Offset, offset)
			}
			offset++
			seen++
		}
	}
	if seen != total {
		t.Fatalf("read %d records, want %d", seen, total)
	}
}
