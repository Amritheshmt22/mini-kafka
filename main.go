// mini-kafka is a log-structured message broker: topics split into partitions,
// each partition an append-only log of segment files with a sparse index and a
// CRC on every record. Producers append, consumers read by offset and commit
// where they got to, and a restart recovers from whatever is on disk.
package main

import (
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"
)

const usage = `mini-kafka - a log-structured message broker

usage:
  mini-kafka broker  -addr :9092 -dir ./data
  mini-kafka create  -addr :9092 -topic events -partitions 3
  mini-kafka produce -addr :9092 -topic events [-key k] [-value v] [-n 1]
  mini-kafka consume -addr :9092 -topic events -partition 0 [-group g] [-n 10]
  mini-kafka topics  -addr :9092
  mini-kafka bench   -addr :9092 -topic events -n 20000
  mini-kafka demo    -dir ./demo-data     (starts its own broker, then shows it working)

flags:
  -addr        broker address (default 127.0.0.1:9092)
  -dir         data directory for the broker (default ./data)
  -segment     segment size in bytes (default 1 MiB)
  -topic       topic name
  -partition   partition number, -1 means "choose by key"
  -key         record key, plain text
  -value       record value, plain text
  -n           how many records to produce or consume
  -group       consumer group name
  -from        earliest, latest or committed (default earliest)
  -binary      read values as base64 instead of plain text
`

func main() {
	if len(os.Args) < 2 {
		fmt.Print(usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	switch cmd {
	case "broker":
		runBroker(args)
	case "create":
		runCreate(args)
	case "produce":
		runProduce(args)
	case "consume":
		runConsume(args)
	case "topics":
		runTopics(args)
	case "bench":
		runBench(args)
	case "demo":
		runDemo(args)
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "mini-kafka: unknown command %q\n\n%s", cmd, usage)
		os.Exit(2)
	}
}

func newFlagSet(name string) (*flag.FlagSet, *string, *string, *int64) {
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	dir := fs.String("dir", "./data", "data directory")
	seg := fs.Int64("segment", 1<<20, "segment size in bytes")
	return fs, addr, dir, seg
}

func runBroker(args []string) {
	fs, addr, dir, seg := newFlagSet("broker")
	fs.Parse(args)
	b, err := NewBroker(*dir, *seg)
	if err != nil {
		fail(err)
	}
	ln, err := b.Serve(*addr)
	if err != nil {
		fail(err)
	}
	fmt.Printf("mini-kafka broker listening on %s, data in %s\n", ln.Addr(), *dir)
	fmt.Printf("topics: %d\n", len(b.Topics()))
	select {} // run until killed
}

func clientFor(addr string) *Client {
	c, err := Dial(addr)
	if err != nil {
		fail(err)
	}
	return c
}

func runCreate(args []string) {
	fs, addr, _, _ := newFlagSet("create")
	topic := fs.String("topic", "", "topic name")
	partitions := fs.Int("partitions", 1, "number of partitions")
	fs.Parse(args)
	if *topic == "" {
		fail(errors.New("create needs -topic"))
	}
	c := clientFor(*addr)
	defer c.Close()
	if err := c.CreateTopic(*topic, *partitions); err != nil {
		fail(err)
	}
	fmt.Printf("topic %q with %d partition(s)\n", *topic, *partitions)
}

func runProduce(args []string) {
	fs, addr, _, _ := newFlagSet("produce")
	topic := fs.String("topic", "", "topic name")
	partition := fs.Int("partition", -1, "partition, -1 chooses by key")
	key := fs.String("key", "", "record key")
	value := fs.String("value", "", "record value")
	count := fs.Int("n", 1, "how many records")
	fs.Parse(args)
	if *topic == "" {
		fail(errors.New("produce needs -topic"))
	}
	c := clientFor(*addr)
	defer c.Close()
	start := time.Now()
	var lastOffset int64
	lastPartition := 0
	for i := 0; i < *count; i++ {
		v := *value
		if *count > 1 {
			v = fmt.Sprintf("%s %d", *value, i)
		}
		p, off, err := c.Produce(*topic, *partition, []byte(*key), []byte(v))
		if err != nil {
			fail(err)
		}
		lastPartition, lastOffset = p, off
	}
	elapsed := time.Since(start)
	if *count > 1 {
		fmt.Printf("produced %d records in %s (%.0f/s), last at partition %d offset %d\n",
			*count, elapsed.Round(time.Millisecond), float64(*count)/elapsed.Seconds(), lastPartition, lastOffset)
		return
	}
	fmt.Printf("partition %d offset %d\n", lastPartition, lastOffset)
}

func runConsume(args []string) {
	fs, addr, _, _ := newFlagSet("consume")
	topic := fs.String("topic", "", "topic name")
	partition := fs.Int("partition", 0, "partition")
	group := fs.String("group", "", "consumer group, needed to commit")
	count := fs.Int("n", 10, "how many records")
	from := fs.String("from", "earliest", "earliest, latest or committed")
	fs.Parse(args)
	if *topic == "" {
		fail(errors.New("consume needs -topic"))
	}
	c := clientFor(*addr)
	defer c.Close()

	var offset int64
	switch *from {
	case "earliest":
		offset = 0
	case "latest":
		_, watermark, err := c.Fetch(*topic, *partition, 0, 1)
		if err != nil && !strings.Contains(err.Error(), "out of range") {
			fail(err)
		}
		offset = watermark
	case "committed":
		if *group == "" {
			fail(errors.New("-from committed needs -group"))
		}
		offsets, err := c.Committed(*group, *topic)
		if err != nil {
			fail(err)
		}
		if *partition < len(offsets) {
			offset = offsets[*partition]
		}
	}

	read := 0
	for read < *count {
		records, _, err := c.Fetch(*topic, *partition, offset, 64*1024)
		if err != nil {
			fail(err)
		}
		if len(records) == 0 {
			break
		}
		for _, r := range records {
			if read >= *count {
				break
			}
			fmt.Printf("%d\t%s\t%s\n", r.Offset, string(r.Key), string(r.Value))
			offset = r.Offset + 1
			read++
		}
	}
	if *group != "" {
		if err := c.Commit(*group, *topic, *partition, offset); err != nil {
			fail(err)
		}
		fmt.Printf("committed %s partition %d at offset %d\n", *group, *partition, offset)
	}
	fmt.Printf("read %d record(s)\n", read)
}

func runTopics(args []string) {
	fs, addr, _, _ := newFlagSet("topics")
	fs.Parse(args)
	c := clientFor(*addr)
	defer c.Close()
	topics, err := c.Topics()
	if err != nil {
		fail(err)
	}
	if len(topics) == 0 {
		fmt.Println("no topics")
		return
	}
	for _, t := range topics {
		fmt.Printf("%-20s %d partition(s) next offsets %v\n", t.Name, t.Partitions, t.NextOffset)
	}
}

func runBench(args []string) {
	fs, addr, _, _ := newFlagSet("bench")
	topic := fs.String("topic", "bench", "topic name")
	count := fs.Int("n", 20000, "records")
	fs.Parse(args)
	c := clientFor(*addr)
	defer c.Close()
	if err := c.CreateTopic(*topic, 1); err != nil {
		fail(err)
	}
	value := []byte("benchmark payload, twenty-ish bytes")
	start := time.Now()
	for i := 0; i < *count; i++ {
		if _, _, err := c.Produce(*topic, 0, nil, value); err != nil {
			fail(err)
		}
	}
	produceTime := time.Since(start)

	read := 0
	var offset int64
	start = time.Now()
	for read < *count {
		records, _, err := c.Fetch(*topic, 0, offset, 512*1024)
		if err != nil {
			fail(err)
		}
		if len(records) == 0 {
			break
		}
		offset = records[len(records)-1].Offset + 1
		read += len(records)
	}
	consumeTime := time.Since(start)
	fmt.Printf("produced %d records in %s (%.0f/s)\n", *count, produceTime.Round(time.Millisecond), float64(*count)/produceTime.Seconds())
	fmt.Printf("consumed %d records in %s (%.0f/s)\n", read, consumeTime.Round(time.Millisecond), float64(read)/consumeTime.Seconds())
}

// runDemo starts a broker in-process and shows the parts that matter: keyed
// partitioning, per-key ordering, a consumer group committing its position,
// and a restart that recovers the log.
func runDemo(args []string) {
	fs, _, dir, seg := newFlagSet("demo")
	fs.Parse(args)
	os.RemoveAll(*dir)
	b, err := NewBroker(*dir, *seg)
	if err != nil {
		fail(err)
	}
	ln, err := b.Serve("127.0.0.1:0")
	if err != nil {
		fail(err)
	}
	addr := ln.Addr().String()
	fmt.Printf("broker on %s, data in %s\n\n", addr, *dir)

	c, err := Dial(addr)
	if err != nil {
		fail(err)
	}
	defer c.Close()
	if err := c.CreateTopic("events", 3); err != nil {
		fail(err)
	}

	for i := 0; i < 6; i++ {
		key := fmt.Sprintf("user-%d", i%3)
		if _, off, err := c.Produce("events", -1, []byte(key), []byte(fmt.Sprintf("event %d for %s", i, key))); err != nil {
			fail(err)
		} else {
			fmt.Printf("produced %-8s -> offset %d\n", key, off)
		}
	}
	topics, _ := c.Topics()
	fmt.Printf("\ntopics: %v\n\n", topics)

	records, watermark, err := c.Fetch("events", 0, 0, 1<<20)
	if err != nil {
		fail(err)
	}
	fmt.Printf("partition 0 holds %d record(s), watermark %d:\n", len(records), watermark)
	for _, r := range records {
		fmt.Printf("  offset %d  key %-8s value %q\n", r.Offset, string(r.Key), string(r.Value))
	}
	if len(records) > 0 {
		if err := c.Commit("reporting", "events", 0, records[len(records)-1].Offset+1); err != nil {
			fail(err)
		}
	}
	offsets, _ := c.Committed("reporting", "events")
	fmt.Printf("\ncommitted offsets for group reporting: %v\n", offsets)

	// Restart: close everything, open the same directory again.
	c.Close()
	b.Close()
	ln.Close()
	b2, err := NewBroker(*dir, *seg)
	if err != nil {
		fail(err)
	}
	defer b2.Close()
	fmt.Printf("\nafter restart, topics: %v\n", b2.Topics())
	again, _, err := b2.Fetch("events", 0, 0, 1<<20)
	if err != nil {
		fail(err)
	}
	fmt.Printf("partition 0 still holds %d record(s)\n", len(again))
	fmt.Printf("group reporting is still at %v\n", b2.Committed("reporting"))
}

func fail(err error) {
	fmt.Fprintf(os.Stderr, "mini-kafka: %v\n", err)
	os.Exit(1)
}

// base64 helpers used by the demo when a value is binary.
func encodeValue(v []byte) string { return base64.StdEncoding.EncodeToString(v) }
