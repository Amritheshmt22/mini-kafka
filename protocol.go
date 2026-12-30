package main

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"time"
)

// The wire protocol is one JSON object per line in each direction. It is not
// the most compact choice, but a message can be read and written by hand with
// netcat, which matters when you are debugging a broker at the wrong time of
// day. Values are base64 so arbitrary bytes survive.

type Request struct {
	Op         string `json:"op"`
	Topic      string `json:"topic,omitempty"`
	Partition  int    `json:"partition,omitempty"`
	Key        string `json:"key,omitempty"`
	Value      string `json:"value,omitempty"`
	Offset     int64  `json:"offset,omitempty"`
	MaxBytes   int    `json:"max_bytes,omitempty"`
	Group      string `json:"group,omitempty"`
	Partitions int    `json:"partitions,omitempty"`
	Count      int    `json:"count,omitempty"`
}

type RecordJSON struct {
	Offset    int64  `json:"offset"`
	Timestamp int64  `json:"timestamp"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

type Response struct {
	OK        bool         `json:"ok"`
	Error     string       `json:"error,omitempty"`
	Offset    int64        `json:"offset,omitempty"`
	Partition int          `json:"partition,omitempty"`
	Records   []RecordJSON `json:"records,omitempty"`
	Watermark int64        `json:"watermark,omitempty"`
	Topics    []TopicInfo  `json:"topics,omitempty"`
	Offsets   []int64      `json:"offsets,omitempty"`
	Count     int          `json:"count,omitempty"`
}

// Serve accepts connections and handles each one in its own goroutine.
func (b *Broker) Serve(addr string) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go b.handle(conn)
		}
	}()
	return ln, nil
}

func (b *Broker) handle(conn net.Conn) {
	defer conn.Close()
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return
		}
		var req Request
		if err := json.Unmarshal(line, &req); err != nil {
			writeResponse(writer, Response{OK: false, Error: "bad request: " + err.Error()})
			continue
		}
		writeResponse(writer, b.dispatch(req))
	}
}

func writeResponse(w *bufio.Writer, resp Response) {
	raw, err := json.Marshal(resp)
	if err != nil {
		raw = []byte(`{"ok":false,"error":"could not encode response"}`)
	}
	w.Write(raw)
	w.WriteByte('\n')
	w.Flush()
}

func (b *Broker) dispatch(req Request) Response {
	switch req.Op {
	case "create":
		if err := b.CreateTopic(req.Topic, req.Partitions); err != nil {
			return Response{Error: err.Error()}
		}
		return Response{OK: true}

	case "produce":
		value, err := base64.StdEncoding.DecodeString(req.Value)
		if err != nil {
			return Response{Error: "value is not base64"}
		}
		key, err := base64.StdEncoding.DecodeString(req.Key)
		if err != nil {
			return Response{Error: "key is not base64"}
		}
		partition, offset, err := b.Produce(req.Topic, req.Partition, key, value, time.Now().UnixMilli())
		if err != nil {
			return Response{Error: err.Error()}
		}
		return Response{OK: true, Partition: partition, Offset: offset}

	case "fetch":
		partition := req.Partition
		if partition < 0 {
			partition = 0
		}
		records, watermark, err := b.Fetch(req.Topic, partition, req.Offset, req.MaxBytes)
		if err != nil {
			return Response{Error: err.Error()}
		}
		out := Response{OK: true, Partition: partition, Watermark: watermark, Count: len(records)}
		for _, r := range records {
			out.Records = append(out.Records, RecordJSON{
				Offset:    r.Offset,
				Timestamp: r.Timestamp,
				Key:       base64.StdEncoding.EncodeToString(r.Key),
				Value:     base64.StdEncoding.EncodeToString(r.Value),
			})
		}
		return out

	case "commit":
		if req.Group == "" {
			return Response{Error: "commit needs a group"}
		}
		if err := b.Commit(req.Group, req.Topic, req.Partition, req.Offset); err != nil {
			return Response{Error: err.Error()}
		}
		return Response{OK: true}

	case "committed":
		if req.Group == "" {
			return Response{Error: "committed needs a group"}
		}
		offsets := b.Committed(req.Group)
		resp := Response{OK: true}
		for i := 0; i < 64; i++ {
			key := fmt.Sprintf("%s/%d", req.Topic, i)
			v, ok := offsets[key]
			if !ok {
				break
			}
			resp.Offsets = append(resp.Offsets, v)
		}
		return resp

	case "topics":
		return Response{OK: true, Topics: b.Topics()}

	case "ping":
		return Response{OK: true}
	}
	return Response{Error: "unknown op " + req.Op}
}

// Client is a tiny client used by the command line and the tests.
type Client struct {
	conn   net.Conn
	reader *bufio.Reader
}

func Dial(addr string) (*Client, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	return &Client{conn: conn, reader: bufio.NewReader(conn)}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) Do(req Request) (Response, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return Response{}, err
	}
	c.conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.conn.Write(append(raw, '\n')); err != nil {
		return Response{}, err
	}
	line, err := c.reader.ReadBytes('\n')
	if err != nil {
		return Response{}, err
	}
	var resp Response
	if err := json.Unmarshal(line, &resp); err != nil {
		return Response{}, err
	}
	if !resp.OK {
		return resp, fmt.Errorf("%s", resp.Error)
	}
	return resp, nil
}

func (c *Client) CreateTopic(name string, partitions int) error {
	_, err := c.Do(Request{Op: "create", Topic: name, Partitions: partitions})
	return err
}

func (c *Client) Produce(topic string, partition int, key, value []byte) (int, int64, error) {
	resp, err := c.Do(Request{
		Op:        "produce",
		Topic:     topic,
		Partition: partition,
		Key:       base64.StdEncoding.EncodeToString(key),
		Value:     base64.StdEncoding.EncodeToString(value),
	})
	if err != nil {
		return 0, 0, err
	}
	return resp.Partition, resp.Offset, nil
}

func (c *Client) Fetch(topic string, partition int, offset int64, maxBytes int) ([]Record, int64, error) {
	resp, err := c.Do(Request{Op: "fetch", Topic: topic, Partition: partition, Offset: offset, MaxBytes: maxBytes})
	if err != nil {
		return nil, 0, err
	}
	out := make([]Record, 0, len(resp.Records))
	for _, r := range resp.Records {
		key, _ := base64.StdEncoding.DecodeString(r.Key)
		value, _ := base64.StdEncoding.DecodeString(r.Value)
		out = append(out, Record{Offset: r.Offset, Timestamp: r.Timestamp, Key: key, Value: value})
	}
	return out, resp.Watermark, nil
}

func (c *Client) Commit(group, topic string, partition int, offset int64) error {
	_, err := c.Do(Request{Op: "commit", Group: group, Topic: topic, Partition: partition, Offset: offset})
	return err
}

func (c *Client) Committed(group, topic string) ([]int64, error) {
	resp, err := c.Do(Request{Op: "committed", Group: group, Topic: topic})
	return resp.Offsets, err
}

func (c *Client) Topics() ([]TopicInfo, error) {
	resp, err := c.Do(Request{Op: "topics"})
	return resp.Topics, err
}
