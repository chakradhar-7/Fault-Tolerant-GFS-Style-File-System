// Package workload drives many concurrent appending clients. Payloads are a
// deterministic function of the request ID and size, so a client restarted
// after a crash can regenerate the bytes of its unfinished appends and resume
// them under their original request IDs.
package workload

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"gfs/internal/client"
	"gfs/internal/durable"
	"gfs/internal/record"
)

// Config configures a workload run.
type Config struct {
	Masters       []string
	LogDir        string // one request log per client lives here
	Clients       int
	Files         []string
	Appends       int           // total requests per client across runs (0 = no limit)
	Duration      time.Duration // stop after this long (0 = no limit)
	MinSize       int           // payload bytes
	MaxSize       int
	Resume        bool   // first retry intents left over from a crashed run
	Abandon       string // "reserve" or "write": leave appends unfinished (recovery experiments)
	CSV           string
	Seed          int64
	AppendTimeout time.Duration
	Durability    durable.Mode
}

// Payload returns the deterministic payload of a request.
func Payload(reqID string, size int) []byte {
	h := fnv.New64a()
	h.Write([]byte(reqID))
	r := rand.New(rand.NewSource(int64(h.Sum64())))
	b := make([]byte, size)
	r.Read(b)
	return b
}

// Summary aggregates a run.
type Summary struct {
	Acked    int64
	Failed   int64
	Dedup    int64
	Resumed  int64
	Attempts int64
	Elapsed  time.Duration
}

type csvSink struct {
	mu sync.Mutex
	f  *os.File
	w  *csv.Writer
}

// CSVHeader names the per-append result columns.
var CSVHeader = []string{"ts_ms", "client", "seq", "path", "bytes", "chunk", "offset", "attempts", "dedup",
	"latency_us", "prepare_us", "write_us", "commit_us", "resumed", "error"}

func openCSV(path string) (*csvSink, error) {
	if path == "" {
		return nil, nil
	}
	_, statErr := os.Stat(path)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	s := &csvSink{f: f, w: csv.NewWriter(f)}
	if statErr != nil {
		s.w.Write(CSVHeader)
	}
	return s, nil
}

func (s *csvSink) row(fields ...string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.w.Write(fields)
	s.w.Flush()
	s.mu.Unlock()
}

func (s *csvSink) close() {
	if s != nil {
		s.w.Flush()
		s.f.Close()
	}
}

func us(d time.Duration) string { return strconv.FormatInt(d.Microseconds(), 10) }

// Run executes the workload until every client finishes, the duration ends
// or ctx is cancelled.
func Run(ctx context.Context, cfg Config) (*Summary, error) {
	if cfg.Clients <= 0 || len(cfg.Files) == 0 {
		return nil, errors.New("workload: need clients and files")
	}
	if cfg.MaxSize < cfg.MinSize {
		cfg.MaxSize = cfg.MinSize
	}
	if err := os.MkdirAll(cfg.LogDir, 0o755); err != nil {
		return nil, err
	}
	sink, err := openCSV(cfg.CSV)
	if err != nil {
		return nil, err
	}
	defer sink.close()
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}

	start := time.Now()
	var sum Summary
	var wg sync.WaitGroup
	errs := make([]error, cfg.Clients)
	for i := 0; i < cfg.Clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = runClient(ctx, cfg, i, sink, &sum)
		}(i)
	}
	wg.Wait()
	sum.Elapsed = time.Since(start)
	for _, err := range errs {
		if err != nil {
			return &sum, err
		}
	}
	return &sum, nil
}

func runClient(ctx context.Context, cfg Config, i int, sink *csvSink, sum *Summary) error {
	cl, err := client.Open(client.Options{
		Masters:       cfg.Masters,
		LogPath:       filepath.Join(cfg.LogDir, fmt.Sprintf("client-%03d.log", i)),
		AppendTimeout: cfg.AppendTimeout,
		Durability:    cfg.Durability,
	})
	if err != nil {
		return err
	}
	defer cl.Close()
	name := fmt.Sprintf("%d", i)
	for _, f := range cfg.Files {
		if err := cl.Create(ctx, f); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}

	report := func(res *client.AppendResult, path string, size int, lat time.Duration, resumed bool, err error) {
		if err != nil {
			atomic.AddInt64(&sum.Failed, 1)
			sink.row(strconv.FormatInt(time.Now().UnixMilli(), 10), name, "", path, strconv.Itoa(size),
				"", "", "", "", us(lat), "", "", "", strconv.FormatBool(resumed), err.Error())
			return
		}
		atomic.AddInt64(&sum.Acked, 1)
		atomic.AddInt64(&sum.Attempts, int64(res.Attempts))
		if res.Dedup {
			atomic.AddInt64(&sum.Dedup, 1)
		}
		if resumed {
			atomic.AddInt64(&sum.Resumed, 1)
		}
		sink.row(strconv.FormatInt(time.Now().UnixMilli(), 10), name, strconv.FormatUint(res.Seq, 10), path,
			strconv.Itoa(size), strconv.FormatUint(res.Chunk, 10), strconv.FormatUint(res.Offset, 10),
			strconv.Itoa(res.Attempts), strconv.FormatBool(res.Dedup), us(lat), us(res.Prepare), us(res.Write),
			us(res.Commit), strconv.FormatBool(resumed), "")
	}

	if cfg.Resume {
		for _, e := range cl.Pending() {
			if ctx.Err() != nil {
				return nil
			}
			size := int(e.Len) - record.HeaderSize
			t0 := time.Now()
			res, err := cl.Resume(ctx, e, Payload(e.Req, size))
			report(res, e.Path, size, time.Since(t0), true, err)
		}
	}

	rng := rand.New(rand.NewSource(cfg.Seed + int64(i)*7919 + time.Now().UnixNano()))
	for ctx.Err() == nil {
		if cfg.Appends > 0 && cl.Issued() >= uint64(cfg.Appends) {
			return nil
		}
		path := cfg.Files[rng.Intn(len(cfg.Files))]
		size := cfg.MinSize + rng.Intn(cfg.MaxSize-cfg.MinSize+1)
		seq := cl.NewSeq()
		payload := Payload(record.ReqID(cl.ID(), seq), size)
		if cfg.Abandon != "" {
			if err := cl.Abandon(ctx, seq, path, payload, cfg.Abandon == "write"); err != nil && ctx.Err() == nil {
				return err
			}
			continue
		}
		t0 := time.Now()
		res, err := cl.AppendSeq(ctx, seq, path, payload)
		if err != nil && ctx.Err() != nil {
			return nil // shutting down; the intent stays unresolved in the log
		}
		report(res, path, size, time.Since(t0), false, err)
	}
	return nil
}
