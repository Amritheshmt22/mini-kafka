package main

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// Broker owns the topics on disk. A topic is a set of partitions, and each
// partition is an independent log: that is what lets a topic be read and
// written in parallel, at the cost of ordering only within a partition.
type Broker struct {
	dir       string
	maxSeg    int64
	mu        sync.RWMutex
	topics    map[string]*Topic
	offsetLog *offsetStore
}

type Topic struct {
	Name       string
	Partitions []*Partition
}

func NewBroker(dir string, maxSegmentBytes int64) (*Broker, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	b := &Broker{dir: dir, maxSeg: maxSegmentBytes, topics: map[string]*Topic{}}
	offsets, err := openOffsetStore(filepath.Join(dir, "consumer-offsets.json"))
	if err != nil {
		return nil, err
	}
	b.offsetLog = offsets
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		// A topic directory holds one directory per partition.
		if err := b.loadTopic(e.Name()); err != nil {
			return nil, err
		}
	}
	return b, nil
}

func (b *Broker) loadTopic(name string) error {
	base := filepath.Join(b.dir, name)
	entries, err := os.ReadDir(base)
	if err != nil {
		return err
	}
	var indices []int
	for _, e := range entries {
		if !e.IsDir() || !strings.HasPrefix(e.Name(), "partition-") {
			continue
		}
		var idx int
		if _, err := fmt.Sscanf(e.Name(), "partition-%d", &idx); err != nil {
			continue
		}
		indices = append(indices, idx)
	}
	if len(indices) == 0 {
		return nil
	}
	sort.Ints(indices)
	t := &Topic{Name: name, Partitions: make([]*Partition, len(indices))}
	for _, idx := range indices {
		p, err := OpenPartition(filepath.Join(base, fmt.Sprintf("partition-%d", idx)), b.maxSeg)
		if err != nil {
			return err
		}
		if idx >= len(t.Partitions) {
			grown := make([]*Partition, idx+1)
			copy(grown, t.Partitions)
			t.Partitions = grown
		}
		t.Partitions[idx] = p
	}
	for i, p := range t.Partitions {
		if p == nil {
			newP, err := OpenPartition(filepath.Join(base, fmt.Sprintf("partition-%d", i)), b.maxSeg)
			if err != nil {
				return err
			}
			t.Partitions[i] = newP
		}
	}
	b.topics[name] = t
	return nil
}

// CreateTopic makes a topic with the given number of partitions. Asking for a
// topic that already exists is not an error, which makes the call idempotent
// for clients that retry.
func (b *Broker) CreateTopic(name string, partitions int) error {
	if name == "" {
		return fmt.Errorf("topic name is empty")
	}
	if partitions <= 0 {
		partitions = 1
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.topics[name]; ok {
		if len(existing.Partitions) >= partitions {
			return nil
		}
	}
	t := &Topic{Name: name, Partitions: make([]*Partition, partitions)}
	for i := 0; i < partitions; i++ {
		p, err := OpenPartition(filepath.Join(b.dir, name, fmt.Sprintf("partition-%d", i)), b.maxSeg)
		if err != nil {
			return err
		}
		t.Partitions[i] = p
	}
	b.topics[name] = t
	return nil
}

func (b *Broker) topic(name string) (*Topic, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	t, ok := b.topics[name]
	if !ok {
		return nil, fmt.Errorf("unknown topic %q", name)
	}
	return t, nil
}

// PartitionFor picks a partition for a key. The same key always lands on the
// same partition, which is what gives per-key ordering without coordination.
func PartitionFor(key []byte, partitions int) int {
	if partitions <= 1 {
		return 0
	}
	h := fnv.New32a()
	h.Write(key)
	return int(h.Sum32() % uint32(partitions))
}

// Produce appends a record. A negative partition means "choose by key".
func (b *Broker) Produce(topicName string, partition int, key, value []byte, timestamp int64) (int, int64, error) {
	t, err := b.topic(topicName)
	if err != nil {
		return 0, 0, err
	}
	if partition < 0 {
		partition = PartitionFor(key, len(t.Partitions))
	}
	if partition >= len(t.Partitions) {
		return 0, 0, fmt.Errorf("partition %d does not exist on %q, which has %d", partition, topicName, len(t.Partitions))
	}
	offset, err := t.Partitions[partition].Append(key, value, timestamp)
	return partition, offset, err
}

// Fetch reads from one partition.
func (b *Broker) Fetch(topicName string, partition int, offset int64, maxBytes int) ([]Record, int64, error) {
	t, err := b.topic(topicName)
	if err != nil {
		return nil, 0, err
	}
	if partition < 0 || partition >= len(t.Partitions) {
		return nil, 0, fmt.Errorf("partition %d does not exist on %q", partition, topicName)
	}
	records, err := t.Partitions[partition].Fetch(offset, maxBytes)
	return records, t.Partitions[partition].NextOffset(), err
}

// TopicInfo is what the client sees when it lists topics.
type TopicInfo struct {
	Name       string  `json:"name"`
	Partitions int     `json:"partitions"`
	NextOffset []int64 `json:"next_offsets"`
}

func (b *Broker) Topics() []TopicInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]TopicInfo, 0, len(b.topics))
	for name, t := range b.topics {
		info := TopicInfo{Name: name, Partitions: len(t.Partitions)}
		for _, p := range t.Partitions {
			info.NextOffset = append(info.NextOffset, p.NextOffset())
		}
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Commit records how far a consumer group has read in one partition.
func (b *Broker) Commit(group, topicName string, partition int, offset int64) error {
	if _, err := b.topic(topicName); err != nil {
		return err
	}
	return b.offsetLog.commit(group, topicName, partition, offset)
}

// Committed returns the stored offsets for a group, keyed by topic/partition.
func (b *Broker) Committed(group string) map[string]int64 {
	return b.offsetLog.snapshot(group)
}

func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	var firstErr error
	for _, t := range b.topics {
		for _, p := range t.Partitions {
			if err := p.close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// offsetStore keeps consumer group positions in one small JSON file, written
// whole on every commit. A real broker keeps them in a topic of their own; for
// one machine this is enough and it survives a restart.
type offsetStore struct {
	path string
	mu   sync.Mutex
	data map[string]map[string]int64 // group -> "topic/partition" -> offset
}

func openOffsetStore(path string) (*offsetStore, error) {
	s := &offsetStore{path: path, data: map[string]map[string]int64{}}
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, err
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &s.data); err != nil {
			return nil, fmt.Errorf("reading %s: %w", path, err)
		}
	}
	return s, nil
}

func offsetKey(topic string, partition int) string {
	return fmt.Sprintf("%s/%d", topic, partition)
}

func (s *offsetStore) commit(group, topic string, partition int, offset int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data[group] == nil {
		s.data[group] = map[string]int64{}
	}
	s.data[group][offsetKey(topic, partition)] = offset
	raw, err := json.Marshal(s.data)
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *offsetStore) snapshot(group string) map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int64{}
	for k, v := range s.data[group] {
		out[k] = v
	}
	return out
}
