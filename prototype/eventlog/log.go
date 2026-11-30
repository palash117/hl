// Package eventlog is a minimal partitioned, replayable log with one consumer
// group, standing in for the Kafka topic orders.v1.
//
// Messages are routed to a partition by hashing the key (order_id), so every
// event of one order is consumed in order by one worker. Delivery is
// at-least-once: a consumer that crashes before Commit sees the message again.
package eventlog

import (
	"hash/fnv"
	"sync"
	"time"
)

// Message on the log.
type Message struct {
	Partition int
	Offset    int64
	Key       string
	Type      string
	At        time.Time // publish time, used for "age of oldest unconsumed" metrics
}

// Log is safe for concurrent use.
type Log struct {
	mu        sync.Mutex
	parts     [][]Message
	committed []int64 // next offset to consume, per partition
}

// New makes a log with n partitions.
func New(n int) *Log {
	return &Log{parts: make([][]Message, n), committed: make([]int64, n)}
}

// Partitions returns the partition count.
func (l *Log) Partitions() int { return len(l.parts) }

// PartitionFor maps a key to its partition.
func (l *Log) PartitionFor(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() % uint32(len(l.parts)))
}

// Publish appends a message for key.
func (l *Log) Publish(key, typ string) Message {
	p := l.PartitionFor(key)
	l.mu.Lock()
	defer l.mu.Unlock()
	m := Message{Partition: p, Offset: int64(len(l.parts[p])), Key: key, Type: typ, At: time.Now()}
	l.parts[p] = append(l.parts[p], m)
	return m
}

// Next returns the next uncommitted message of partition p.
func (l *Log) Next(p int) (Message, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	off := l.committed[p]
	if off >= int64(len(l.parts[p])) {
		return Message{}, false
	}
	return l.parts[p][off], true
}

// Commit marks everything up to and including offset as consumed.
func (l *Log) Commit(p int, offset int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if offset+1 > l.committed[p] {
		l.committed[p] = offset + 1
	}
}

// Lag is the total number of unconsumed messages and the age of the oldest.
func (l *Log) Lag(now time.Time) (int64, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var n int64
	var oldest time.Duration
	for p, msgs := range l.parts {
		n += int64(len(msgs)) - l.committed[p]
		if off := l.committed[p]; off < int64(len(msgs)) {
			if age := now.Sub(msgs[off].At); age > oldest {
				oldest = age
			}
		}
	}
	return n, oldest
}
