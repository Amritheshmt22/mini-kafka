# mini-kafka

A log-structured message broker in Go, standard library only. Topics are split
into partitions, each partition is an append-only log of segment files, and
every record carries its own offset, timestamp, key, value and CRC. Producers
append, consumers read by offset and commit where they got to, and a restart
recovers the log from whatever is on disk.

It is the shape of Kafka without the cluster: the parts that matter for
understanding why a log-based broker works at all.

```
$ ./mini-kafka demo -dir /tmp/demo
broker on 127.0.0.1:46049, data in /tmp/demo

produced user-0   -> offset 0
produced user-1   -> offset 0
produced user-2   -> offset 1
produced user-0   -> offset 1
produced user-1   -> offset 2
produced user-2   -> offset 3

topics: [{events 3 [2 4 0]}]

partition 0 holds 2 record(s), watermark 2:
  offset 0  key user-0   value "event 0 for user-0"
  offset 1  key user-0   value "event 3 for user-0"

committed offsets for group reporting: [2]

after restart, topics: [{events 3 [2 4 0]}]
partition 0 still holds 2 record(s)
group reporting is still at map[events/0:2]
```

## What it does

* **Append-only partitions.** A partition is a directory of segment files. A
  record is written once, at the end, and never modified. Readers are just
  seeking to an offset, which is why reads and writes do not block each other.
* **Durability you can reason about.** Every record has a CRC32 over its
  offset, timestamp, lengths, key and value. On startup the log is replayed
  from the start of each segment, and the first record that does not check out
  ends the log: the file is truncated there, because anything after a bad
  record was never acknowledged to a producer.
* **Segments and a sparse index.** The log rolls over to a new segment when the
  current one reaches its size limit, and an index entry is written every few
  records. A read for offset 37 seeks to the nearest indexed offset and scans
  forward a few records, instead of scanning the whole file.
* **Keyed partitioning.** A topic has N partitions and a record's key decides
  which one it lands in, by FNV-1a hash. The same key always goes to the same
  partition, so per-key ordering holds without any coordination.
* **Consumer offsets.** A consumer group commits the offset it has reached, and
  that survives a restart, so a consumer resumes instead of re-reading.
* **Retention by time.** Whole segments older than a cutoff are deleted, so a
  partition does not grow for ever.

## How it works

**The record format** is fixed-width header, then key, then value:

```
crc32 (4) | offset (8) | timestamp (8) | keylen (4) | vallen (4) | header bytes (4) | key | value
```

The CRC covers everything after itself. The offset inside the record is checked
against the expected next offset during recovery, so a record that is intact but
out of place is also rejected.

**Recovery** walks each segment, checking CRCs until one fails. Everything up to
the last valid record is kept; the rest is truncated and synced. That is the
difference between a log and a file of bytes: a half-written record at the end
is not data, and pretending it is would hand a consumer a corrupt value.

**Reading** is `seek` plus a forward scan. The sparse index maps offset to file
position every few records, so a read of offset 100,000 in a million-record
segment opens the index, finds the closest entry at or before it, and scans at
most a handful of records from there.

**Fetching in a loop** returns records in order, respecting a byte budget. The
budget is what makes a fetch return a bounded chunk rather than the whole log.

**Partitioning** uses `fnv32a(key) % partitions`. No key means the caller picks
a partition; the client passes -1 and the broker chooses by key, which for an
empty key is partition 0.

**Consumer offsets** live in one small JSON file that is rewritten atomically
(write a temp file, rename) on every commit. A real broker keeps them in a
compacted topic of its own; for a single machine this is honest and it survives
a restart.

**The protocol** is one JSON object per line in each direction, with values in
base64. It is not the most compact choice, but you can drive the broker with
netcat when something looks wrong, and that has been worth more than the bytes
it costs.

## Key files

| file | what is in it |
| --- | --- |
| `log.go` | records, segments, the sparse index, recovery, fetch, retention |
| `broker.go` | topics, partitions, keyed routing, consumer offsets |
| `protocol.go` | the JSON line protocol, the server and the client |
| `main.go` | `broker`, `create`, `produce`, `consume`, `topics`, `bench`, `demo` |
| `log_test.go` | append, fetch, recovery, torn writes, rollover, retention |
| `broker_test.go` | end to end over TCP, concurrency, restart, commits |

## How to run

```sh
go build -o mini-kafka .

./mini-kafka demo                                  # in-process broker, two partitions, a restart
./mini-kafka broker -addr :9092 -dir ./data        # a broker you can talk to
./mini-kafka create -addr :9092 -topic events -partitions 3
./mini-kafka produce -addr :9092 -topic events -key user-1 -value hello
./mini-kafka produce -addr :9092 -topic events -value "no key" -n 100
./mini-kafka consume -addr :9092 -topic events -partition 0 -group readers -n 20
./mini-kafka consume -addr :9092 -topic events -partition 0 -group readers -from committed -n 20
./mini-kafka topics -addr :9092
./mini-kafka bench -addr :9092 -topic bench -n 20000
```

Tests:

```sh
go test ./...          # 19 tests, no network needed
go test -race ./...    # the concurrency tests under the race detector
```

## What the tests check

19 tests. The ones that matter:

* **Torn writes.** `TestRecoveryTruncatesTornWrite` appends half a record header
  and garbage to a segment, the way a crash mid-append leaves a file, and
  requires the log to drop it and keep the four records before it.
* **Rollover.** `TestSegmentRolloverAndFetchAcrossSegments` writes with a 200
  byte segment limit so the log rolls over constantly, then requires all 40
  records back in order.
* **Fetching in a loop.** `TestFetchLoopReadsEveryRecordOnce` writes 5,000
  records across several segments and reads them back with a 32 KB budget,
  requiring every offset exactly once. This is the regression test for the bug
  described below.
* **Concurrent producers.** `TestConcurrentProducersGetUniqueOffsets` runs 8
  producers over separate connections, 50 records each, and requires the 400
  offsets to be unique and dense.
* **Per-key ordering.** `TestKeyedProduceKeepsOrderPerKey` sends 30 records for
  three keys across three partitions and requires each key's records to arrive
  in order on one partition.
* **Restart.** `TestBrokerRestartRecoversEverything` produces, commits, closes
  the broker, opens a new one on the same directory, and requires the topics,
  the records and the committed offsets all to be there.

Measured on one machine, one partition, 38 byte records, no fsync per append:

| run | produced | consumed |
| --- | --- | --- |
| 20,000 records | 864 ms (23,158/s) | 50 ms (396,934/s) |
| 50,000 records | 2.3 s (21,790/s) | 133 ms (375,390/s) |

The asymmetry is the point of a log: appends go through a CRC and a write per
record over a request/response protocol, while reads are a single fetch that
walks a segment sequentially.

## The bug this project found

The first version of `Fetch` walked the segments and, for each one, read as much
as the byte budget allowed. When the budget ran out partway through a segment,
the next segment was still visited, with the offset it had reached in the
*previous* segment. That offset is before the next segment's base, so the seek
landed at the start of the next segment and the records in between were never
returned.

Nothing failed. `go test ./...` was green, because every test either read a
single segment or read everything in one call. The benchmark found it: 20,000
records produced, 12,174 consumed, exit code 0. A lossy read that reports
success is the worst kind of bug in a log, because the whole promise of a log is
that a committed offset means the records before it were read.

The fix is to stop the whole fetch when the budget runs out inside a segment
rather than moving on, plus a guard that skips any record before the requested
offset. `TestFetchLoopReadsEveryRecordOnce` now covers it.

## Limits, honestly

* **One broker, no replication.** If the disk dies, the log is gone. Kafka's
  real answer to this is replicating partitions across brokers, which this does
  not do.
* **No fsync per append.** Records are written to the file but not synced on
  every produce, so a power cut can lose the last few. Recovery keeps the log
  consistent; it does not promise the last record survived. `Sync()` on
  truncation is the only fsync in the write path.
* **No consumer group coordination.** A group commits offsets, but nothing
  assigns partitions to members or rebalances when one leaves. Two consumers in
  one group will read the same records.
* **Retention is whole-segment.** A segment that straddles the cutoff keeps the
  old records it holds, which is also how Kafka behaves, but it means retention
  is only as precise as the segment size.
* **The JSON protocol is slow and chatty.** One request and one response per
  record on produce is why the produce rate is 20k/s rather than millions.
  Batching and a binary protocol are the obvious next step.
* **No TLS and no authentication.** It listens on plain TCP and trusts anyone
  who connects.

## What I learned

The interesting part of a log is not appending; it is the boundary between
"written" and "durable". A CRC and a replay on startup is what lets a half
written record at the end of a file be treated as noise instead of data, and
that single decision is what makes crash recovery something you can reason about
rather than hope for.

The other lesson was about tests that pass for the wrong reason. Every test I
had written fetched from a single segment or fetched everything at once, so a
bug in the seam between segments was invisible. It took a benchmark that counted
what came back to find it. A test that asserts the number of records in equals
the number out is worth more than a dozen that assert a value.

## AI assistance

Built with an AI assistant (Claude, through Instinct) doing the implementation,
the tests and this README, working from a request for a bigger interview-worthy
project. The design, the bug and the limits are described above; read it as
assisted work rather than hand-written code.
