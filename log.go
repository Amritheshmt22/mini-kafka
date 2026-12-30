package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// A partition log is a directory of segment files. Records are appended to the
// newest segment, and each record carries its own offset, timestamp, key and
// value with a CRC, so a torn write at the end of a file can be detected and
// dropped on recovery instead of being served as data.

const (
	recordHeaderBytes = 4 + 8 + 8 + 4 + 4 + 4 // crc, offset, timestamp, keylen, valuelen, headers
	segmentSuffix     = ".log"
	indexSuffix       = ".idx"
	// indexEvery controls how often an offset is written to the sparse index.
	// A lookup seeks to the nearest indexed offset and scans forward from there,
	// which keeps the index small for long logs.
	indexEvery = 4
)

// Record is one entry of a partition log.
type Record struct {
	Offset    int64  `json:"offset"`
	Timestamp int64  `json:"timestamp"`
	Key       []byte `json:"key"`
	Value     []byte `json:"value"`
}

// ErrOffsetOutOfRange is returned when a fetch asks for an offset the log has
// never held, as opposed to one it has already deleted.
var ErrOffsetOutOfRange = errors.New("offset out of range")

type segment struct {
	base    int64 // the offset of the first record in this segment
	path    string
	index   *os.File
	data    *os.File
	size    int64
	nextOff int64
	entries int
	mu      sync.Mutex
}

func segmentPath(dir string, base int64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", base, segmentSuffix))
}

func indexPath(dir string, base int64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", base, indexSuffix))
}

func openSegment(dir string, base int64) (*segment, error) {
	data, err := os.OpenFile(segmentPath(dir, base), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	index, err := os.OpenFile(indexPath(dir, base), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		data.Close()
		return nil, err
	}
	info, err := data.Stat()
	if err != nil {
		data.Close()
		index.Close()
		return nil, err
	}
	s := &segment{base: base, path: data.Name(), data: data, index: index, size: info.Size(), nextOff: base}
	if err := s.recover(); err != nil {
		data.Close()
		index.Close()
		return nil, err
	}
	return s, nil
}

// recover walks the segment from the start, checking every record's CRC. The
// first record that does not check out ends the log: everything from there on
// was never acknowledged to a producer, so it is truncated away.
func (s *segment) recover() error {
	if _, err := s.data.Seek(0, io.SeekStart); err != nil {
		return err
	}
	var off int64
	var valid int64
	reader := s.data
	buf := make([]byte, recordHeaderBytes)
	next := s.base
	for {
		if _, err := io.ReadFull(reader, buf); err != nil {
			break
		}
		crc := binary.BigEndian.Uint32(buf[0:4])
		recordOff := int64(binary.BigEndian.Uint64(buf[4:12]))
		keyLen := binary.BigEndian.Uint32(buf[20:24])
		valLen := binary.BigEndian.Uint32(buf[24:28])
		body := make([]byte, int(keyLen)+int(valLen))
		if _, err := io.ReadFull(reader, body); err != nil {
			break
		}
		sum := crc32.NewIEEE()
		sum.Write(buf[4:])
		sum.Write(body)
		if sum.Sum32() != crc {
			break
		}
		if recordOff != next {
			break
		}
		off += int64(recordHeaderBytes) + int64(keyLen) + int64(valLen)
		valid = off
		next++
	}
	if valid != s.size {
		if err := s.data.Truncate(valid); err != nil {
			return err
		}
		if err := s.data.Sync(); err != nil {
			return err
		}
		s.size = valid
	}
	s.nextOff = next
	if _, err := s.data.Seek(s.size, io.SeekStart); err != nil {
		return err
	}
	return nil
}

// append writes one record and returns its offset.
func (s *segment) append(key, value []byte, timestamp int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	offset := s.nextOff
	buf := make([]byte, recordHeaderBytes+len(key)+len(value))
	binary.BigEndian.PutUint64(buf[4:12], uint64(offset))
	binary.BigEndian.PutUint64(buf[12:20], uint64(timestamp))
	binary.BigEndian.PutUint32(buf[20:24], uint32(len(key)))
	binary.BigEndian.PutUint32(buf[24:28], uint32(len(value)))
	copy(buf[recordHeaderBytes:], key)
	copy(buf[recordHeaderBytes+len(key):], value)
	sum := crc32.NewIEEE()
	sum.Write(buf[4:])
	binary.BigEndian.PutUint32(buf[0:4], sum.Sum32())
	if _, err := s.data.Write(buf); err != nil {
		return 0, err
	}
	s.size += int64(len(buf))
	s.nextOff++
	if s.entries%indexEvery == 0 {
		entry := make([]byte, 12)
		binary.BigEndian.PutUint64(entry[0:8], uint64(offset))
		binary.BigEndian.PutUint32(entry[8:12], uint32(s.size-int64(len(buf))))
		if _, err := s.index.Write(entry); err != nil {
			return 0, err
		}
	}
	s.entries++
	return offset, nil
}

// readFrom returns up to maxBytes of records starting at offset.
func (s *segment) readFrom(offset int64, maxBytes int) ([]Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pos, err := s.positionOf(offset)
	if err != nil {
		return nil, err
	}
	if _, err := s.data.Seek(pos, io.SeekStart); err != nil {
		return nil, err
	}
	var out []Record
	used := 0
	buf := make([]byte, recordHeaderBytes)
	for {
		if _, err := io.ReadFull(s.data, buf); err != nil {
			return out, nil // clean end of segment
		}
		recordOff := int64(binary.BigEndian.Uint64(buf[4:12]))
		if recordOff < offset {
			keyLen := binary.BigEndian.Uint32(buf[20:24])
			valLen := binary.BigEndian.Uint32(buf[24:28])
			if _, err := s.data.Seek(int64(keyLen+valLen), io.SeekCurrent); err != nil {
				return out, err
			}
			continue
		}
		keyLen := int(binary.BigEndian.Uint32(buf[20:24]))
		valLen := int(binary.BigEndian.Uint32(buf[24:28]))
		body := make([]byte, keyLen+valLen)
		if _, err := io.ReadFull(s.data, body); err != nil {
			return out, nil
		}
		if used > 0 && used+recordHeaderBytes+keyLen+valLen > maxBytes {
			// Put the record back by seeking to where it starts.
			if _, err := s.data.Seek(-int64(recordHeaderBytes+keyLen+valLen), io.SeekCurrent); err != nil {
				return out, err
			}
			return out, nil
		}
		out = append(out, Record{
			Offset:    recordOff,
			Timestamp: int64(binary.BigEndian.Uint64(buf[12:20])),
			Key:       body[:keyLen],
			Value:     body[keyLen:],
		})
		used += recordHeaderBytes + keyLen + valLen
	}
}

// positionOf finds the file position of the record with this offset, using the
// sparse index and then scanning forward.
func (s *segment) positionOf(offset int64) (int64, error) {
	indexedOff, indexedPos, err := s.lastIndexEntryAtOrBefore(offset)
	if err != nil {
		return 0, err
	}
	pos := indexedPos
	current := indexedOff
	if _, err := s.data.Seek(pos, io.SeekStart); err != nil {
		return 0, err
	}
	buf := make([]byte, recordHeaderBytes)
	for current < offset {
		if _, err := io.ReadFull(s.data, buf); err != nil {
			return 0, ErrOffsetOutOfRange
		}
		keyLen := int64(binary.BigEndian.Uint32(buf[20:24]))
		valLen := int64(binary.BigEndian.Uint32(buf[24:28]))
		pos += int64(recordHeaderBytes) + keyLen + valLen
		if _, err := s.data.Seek(pos, io.SeekStart); err != nil {
			return 0, err
		}
		current++
	}
	return pos, nil
}

func (s *segment) lastIndexEntryAtOrBefore(offset int64) (int64, int64, error) {
	if _, err := s.index.Seek(0, io.SeekStart); err != nil {
		return 0, 0, err
	}
	bestOff, bestPos := s.base, int64(0)
	entry := make([]byte, 12)
	for {
		if _, err := io.ReadFull(s.index, entry); err != nil {
			break
		}
		o := int64(binary.BigEndian.Uint64(entry[0:8]))
		p := int64(binary.BigEndian.Uint32(entry[8:12]))
		if o > offset {
			break
		}
		bestOff, bestPos = o, p
	}
	return bestOff, bestPos, nil
}

func (s *segment) close() error {
	err1 := s.data.Close()
	err2 := s.index.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

// Partition is an ordered, append-only log split into segments.
type Partition struct {
	dir      string
	mu       sync.RWMutex
	segments []*segment
	maxBytes int64
	// nextOffset is the offset the next record will get.
	nextOffset int64
}

// OpenPartition opens or creates a partition in dir.
func OpenPartition(dir string, maxSegmentBytes int64) (*Partition, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if maxSegmentBytes <= 0 {
		maxSegmentBytes = 1 << 20
	}
	p := &Partition{dir: dir, maxBytes: maxSegmentBytes}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, segmentSuffix) {
			continue
		}
		base, err := strconv.ParseInt(strings.TrimSuffix(name, segmentSuffix), 10, 64)
		if err != nil {
			continue
		}
		bases = append(bases, base)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	for _, base := range bases {
		seg, err := openSegment(dir, base)
		if err != nil {
			return nil, err
		}
		p.segments = append(p.segments, seg)
	}
	if len(p.segments) == 0 {
		seg, err := openSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		p.segments = append(p.segments, seg)
	}
	last := p.segments[len(p.segments)-1]
	p.nextOffset = last.nextOff
	return p, nil
}

// Append adds a record and returns its offset.
func (p *Partition) Append(key, value []byte, timestamp int64) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	last := p.segments[len(p.segments)-1]
	if last.size >= p.maxBytes {
		next, err := openSegment(p.dir, p.nextOffset)
		if err != nil {
			return 0, err
		}
		p.segments = append(p.segments, next)
		last = next
	}
	offset, err := last.append(key, value, timestamp)
	if err != nil {
		return 0, err
	}
	p.nextOffset = offset + 1
	return offset, nil
}

// Fetch returns up to maxBytes of records from offset onward.
func (p *Partition) Fetch(offset int64, maxBytes int) ([]Record, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if offset < p.firstOffset() || offset > p.nextOffset {
		return nil, ErrOffsetOutOfRange
	}
	if maxBytes <= 0 {
		maxBytes = 64 * 1024
	}
	var out []Record
	remaining := maxBytes
	for _, seg := range p.segments {
		if seg.nextOff <= offset {
			continue
		}
		records, err := seg.readFrom(offset, remaining)
		if err != nil {
			return out, err
		}
		for _, r := range records {
			// A record from before the requested offset would mean the caller
			// sees data twice; skip it rather than trust the seek.
			if r.Offset < offset {
				continue
			}
			out = append(out, r)
			remaining -= recordHeaderBytes + len(r.Key) + len(r.Value)
		}
		if len(records) > 0 {
			offset = records[len(records)-1].Offset + 1
		}
		if remaining <= 0 {
			break
		}
		// If the byte budget stopped us inside this segment, the fetch is over:
		// moving on to the next segment would skip everything still unread here.
		if offset < seg.nextOff {
			break
		}
	}
	return out, nil
}

// NextOffset is the offset the next appended record will receive.
func (p *Partition) NextOffset() int64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.nextOffset
}

func (p *Partition) firstOffset() int64 {
	if len(p.segments) == 0 {
		return 0
	}
	return p.segments[0].base
}

// Retain deletes whole segments whose last offset is older than the given
// timestamp, which is how a broker keeps a partition from growing for ever.
func (p *Partition) Retain(olderThan int64) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	deleted := 0
	for len(p.segments) > 1 {
		seg := p.segments[0]
		lastTS, ok := seg.lastTimestamp()
		if !ok || lastTS >= olderThan {
			break
		}
		if err := seg.close(); err != nil {
			return deleted, err
		}
		if err := os.Remove(segmentPath(p.dir, seg.base)); err != nil {
			return deleted, err
		}
		if err := os.Remove(indexPath(p.dir, seg.base)); err != nil && !os.IsNotExist(err) {
			return deleted, err
		}
		p.segments = p.segments[1:]
		deleted++
	}
	return deleted, nil
}

func (s *segment) lastTimestamp() (int64, bool) {
	if s.size == 0 {
		return 0, false
	}
	records, err := s.readFrom(s.nextOff-1, 1<<20)
	if err != nil || len(records) == 0 {
		return 0, false
	}
	return records[len(records)-1].Timestamp, true
}

func (p *Partition) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var firstErr error
	for _, seg := range p.segments {
		if err := seg.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
