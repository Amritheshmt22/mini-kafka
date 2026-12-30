package main

import (
	"fmt"
	"sort"
	"sync"
	"testing"
)

// startBroker brings up a broker on a random port and returns its address plus
// a cleanup function, so each test works against a real TCP connection.
func startBroker(t *testing.T, dir string, segBytes int64) (*Broker, string) {
	t.Helper()
	b, err := NewBroker(dir, segBytes)
	if err != nil {
		t.Fatalf("new broker: %v", err)
	}
	ln, err := b.Serve("127.0.0.1:0")
	if err != nil {
		t.Fatalf("serve: %v", err)
	}
	t.Cleanup(func() {
		ln.Close()
		b.Close()
	})
	return b, ln.Addr().String()
}

func TestPartitionForSameKeyIsStable(t *testing.T) {
	first := PartitionFor([]byte("user-42"), 7)
	for i := 0; i < 50; i++ {
		if got := PartitionFor([]byte("user-42"), 7); got != first {
			t.Fatalf("the same key went to partition %d and then %d", first, got)
		}
	}
	if PartitionFor([]byte("anything"), 1) != 0 {
		t.Error("a single partition topic did not route to partition 0")
	}
	seen := map[int]bool{}
	for i := 0; i < 100; i++ {
		seen[PartitionFor([]byte(fmt.Sprintf("key-%d", i)), 3)] = true
	}
	if len(seen) != 3 {
		t.Errorf("keys only reached %d of 3 partitions", len(seen))
	}
}

func TestProduceAndFetchOverTCP(t *testing.T) {
	_, addr := startBroker(t, t.TempDir(), 1<<20)
	c, err := Dial(addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	if err := c.CreateTopic("logs", 1); err != nil {
		t.Fatalf("create: %v", err)
	}
	for i := 0; i < 10; i++ {
		if _, off, err := c.Produce("logs", 0, nil, []byte(fmt.Sprintf("line %d", i))); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		} else if off != int64(i) {
			t.Fatalf("offset %d, want %d", off, i)
		}
	}
	records, watermark, err := c.Fetch("logs", 0, 0, 1<<20)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) != 10 {
		t.Fatalf("fetched %d records, want 10", len(records))
	}
	if watermark != 10 {
		t.Errorf("watermark = %d, want 10", watermark)
	}
	if string(records[4].Value) != "line 4" {
		t.Errorf("record 4 value = %q", records[4].Value)
	}
}

func TestKeyedProduceKeepsOrderPerKey(t *testing.T) {
	_, addr := startBroker(t, t.TempDir(), 1<<20)
	c, _ := Dial(addr)
	defer c.Close()
	c.CreateTopic("events", 3)
	for i := 0; i < 30; i++ {
		key := fmt.Sprintf("user-%d", i%3)
		if _, _, err := c.Produce("events", -1, []byte(key), []byte(fmt.Sprintf("%s/%d", key, i))); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}
	// Every record for one key must be in the same partition and in order.
	for key := 0; key < 3; key++ {
		name := fmt.Sprintf("user-%d", key)
		partition := PartitionFor([]byte(name), 3)
		records, _, err := c.Fetch("events", partition, 0, 1<<20)
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		last := -1
		for _, r := range records {
			if string(r.Key) != name {
				continue
			}
			var n int
			fmt.Sscanf(string(r.Value), name+"/%d", &n)
			if n <= last {
				t.Fatalf("%s arrived out of order: %d after %d", name, n, last)
			}
			last = n
		}
	}
}

func TestConsumerGroupCommitAndResume(t *testing.T) {
	_, addr := startBroker(t, t.TempDir(), 1<<20)
	c, _ := Dial(addr)
	defer c.Close()
	c.CreateTopic("jobs", 1)
	for i := 0; i < 6; i++ {
		c.Produce("jobs", 0, nil, []byte(fmt.Sprintf("job %d", i)))
	}
	records, _, _ := c.Fetch("jobs", 0, 0, 1<<20)
	if len(records) != 6 {
		t.Fatalf("got %d records", len(records))
	}
	if err := c.Commit("workers", "jobs", 0, 4); err != nil {
		t.Fatalf("commit: %v", err)
	}
	offsets, err := c.Committed("workers", "jobs")
	if err != nil {
		t.Fatalf("committed: %v", err)
	}
	if len(offsets) != 1 || offsets[0] != 4 {
		t.Fatalf("committed offsets = %v, want [4]", offsets)
	}
	// Resuming from the committed offset must skip what was already handled.
	rest, _, err := c.Fetch("jobs", 0, offsets[0], 1<<20)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(rest) != 2 || string(rest[0].Value) != "job 4" {
		t.Fatalf("resume returned %v", rest)
	}
}

func TestConcurrentProducersGetUniqueOffsets(t *testing.T) {
	_, addr := startBroker(t, t.TempDir(), 1<<20)
	setup, _ := Dial(addr)
	setup.CreateTopic("hot", 1)
	setup.Close()

	const producers = 8
	const each = 50
	var wg sync.WaitGroup
	seen := make([][]int64, producers)
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			c, err := Dial(addr)
			if err != nil {
				t.Errorf("dial: %v", err)
				return
			}
			defer c.Close()
			for i := 0; i < each; i++ {
				_, off, err := c.Produce("hot", 0, nil, []byte(fmt.Sprintf("p%d-%d", p, i)))
				if err != nil {
					t.Errorf("produce: %v", err)
					return
				}
				seen[p] = append(seen[p], off)
			}
		}(p)
	}
	wg.Wait()

	var all []int64
	for _, offsets := range seen {
		all = append(all, offsets...)
	}
	if len(all) != producers*each {
		t.Fatalf("got %d offsets, want %d", len(all), producers*each)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	for i, off := range all {
		if off != int64(i) {
			t.Fatalf("offset %d at position %d: offsets are not unique and dense", off, i)
		}
	}
}

func TestBrokerRestartRecoversEverything(t *testing.T) {
	dir := t.TempDir()
	b, addr := startBroker(t, dir, 1<<20)
	c, _ := Dial(addr)
	c.CreateTopic("durable", 2)
	for i := 0; i < 20; i++ {
		c.Produce("durable", i%2, []byte("k"), []byte(fmt.Sprintf("record %d", i)))
	}
	c.Commit("readers", "durable", 0, 7)
	c.Close()
	b.Close()

	// A new broker over the same directory, as after a crash and restart.
	b2, addr2 := startBroker(t, dir, 1<<20)
	_ = b2
	c2, err := Dial(addr2)
	if err != nil {
		t.Fatalf("dial after restart: %v", err)
	}
	defer c2.Close()
	topics, err := c2.Topics()
	if err != nil {
		t.Fatalf("topics: %v", err)
	}
	if len(topics) != 1 || topics[0].Name != "durable" || topics[0].Partitions != 2 {
		t.Fatalf("topics after restart = %v", topics)
	}
	records, _, err := c2.Fetch("durable", 0, 0, 1<<20)
	if err != nil {
		t.Fatalf("fetch after restart: %v", err)
	}
	if len(records) != 10 {
		t.Errorf("partition 0 has %d records after restart, want 10", len(records))
	}
	offsets, _ := c2.Committed("readers", "durable")
	if len(offsets) != 1 || offsets[0] != 7 {
		t.Errorf("committed offsets after restart = %v, want [7]", offsets)
	}
}

func TestUnknownTopicIsAnError(t *testing.T) {
	_, addr := startBroker(t, t.TempDir(), 1<<20)
	c, _ := Dial(addr)
	defer c.Close()
	if _, _, err := c.Produce("nope", 0, nil, []byte("x")); err == nil {
		t.Error("producing to an unknown topic was allowed")
	}
	if _, _, err := c.Fetch("nope", 0, 0, 1024); err == nil {
		t.Error("fetching from an unknown topic was allowed")
	}
}

func TestFetchHonoursMaxBytes(t *testing.T) {
	_, addr := startBroker(t, t.TempDir(), 1<<20)
	c, _ := Dial(addr)
	defer c.Close()
	c.CreateTopic("bulk", 1)
	payload := make([]byte, 200)
	for i := 0; i < 20; i++ {
		c.Produce("bulk", 0, nil, payload)
	}
	records, _, err := c.Fetch("bulk", 0, 0, 600)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) == 0 || len(records) >= 20 {
		t.Fatalf("got %d records for a 600 byte limit", len(records))
	}
}

func TestCreateTopicIsIdempotent(t *testing.T) {
	_, addr := startBroker(t, t.TempDir(), 1<<20)
	c, _ := Dial(addr)
	defer c.Close()
	if err := c.CreateTopic("idem", 2); err != nil {
		t.Fatalf("first create: %v", err)
	}
	if err := c.CreateTopic("idem", 2); err != nil {
		t.Fatalf("second create: %v", err)
	}
	topics, _ := c.Topics()
	if len(topics) != 1 {
		t.Errorf("got %d topics, want 1", len(topics))
	}
}
