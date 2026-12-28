package main

import (
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultURL         = "https://speed.omarchy.org"
	defaultConnections = 8
	maxConnections     = 16
	userAgent          = "Omarchy-Speedtest/1.0 (+https://omarchy.org)"
)

// The service offers downloads of exactly these sizes and takes uploads of
// up to 64 MiB. Uploads start smaller so slow uplinks still finish a
// request inside the window, and stop at 8 MiB so each request stays short.
var (
	downloadSizes = []int64{64 << 10, 1 << 20, 8 << 20, 32 << 20, 64 << 20}
	uploadSizes   = []int64{16 << 10, 64 << 10, 1 << 20, 8 << 20}
)

type mode int

const (
	probe mode = iota
	download
	upload
)

type config struct {
	url         string
	tls         *tls.Config // nil for the system roots
	connections int
	warmup      time.Duration // connecting and warming every connection
	window      time.Duration // measured transfer time
	drain       time.Duration // extra time for the last uploads to be confirmed
	proxy       func(*http.Request) (*url.URL, error)
	test        *testHooks // nil outside tests
}

// testHooks are knobs only tests turn.
type testHooks struct {
	// Count uploads only by confirmed requests, even where the kernel can
	// say what was acknowledged, to exercise that path.
	confirmedOnly bool
	// Runs on each new socket before it connects, to slow connecting down.
	dialControl func(network, address string, c syscall.RawConn) error
	// Told when the measurement window opens, and when its upload count
	// has been read, with the count read; returning late holds the count
	// back from run.
	opened func(time.Time)
	read   func(time.Time, int64)
}

func defaultConfig() config {
	return config{
		url:         defaultURL,
		connections: defaultConnections,
		warmup:      6 * time.Second,
		window:      5 * time.Second,
		drain:       3 * time.Second,
		proxy:       http.ProxyFromEnvironment,
	}
}

type result struct {
	Bytes       int64   `json:"bytes"`
	Seconds     float64 `json:"seconds"`
	Mbps        float64 `json:"mbps"`
	Connections int     `json:"connections"`
}

func mbps(bytes int64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(bytes) * 8 / elapsed.Seconds() / 1e6
}

// run measures one direction over cfg.connections persistent connections.
// It counts only payload bytes that belong to the measurement, never
// connection warm-up or other traffic on the machine, and calls progress
// with the running rate in Mbps until every connection has finished.
func run(ctx context.Context, cfg config, dir mode, progress func(float64)) (result, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type end struct {
		at   time.Time
		err  error
		late bool // the upload window had closed when it failed
	}
	var closing uploadClose
	type warmed struct {
		w   *worker
		err error
	}
	workers := make([]*worker, cfg.connections)
	ready := make(chan warmed, cfg.connections)
	done := make(chan end, cfg.connections)
	gate := make(chan struct{})
	var started time.Time

	win := newDownloadWindow(cfg.window)
	defer win.stop()
	warmupEnd := time.Now().Add(cfg.warmup)
	for i := range workers {
		w := newWorker(cfg, dir)
		w.win = win
		workers[i] = w
		go func() {
			defer w.client.CloseIdleConnections()
			if err := w.warm(ctx, warmupEnd); err != nil {
				ready <- warmed{w, err}
				return
			}
			ready <- warmed{w, nil}
			select {
			case <-gate:
			case <-ctx.Done():
				return
			}
			at, err := w.measure(ctx, started, cfg, &closing)
			late := err != nil && closing.fail(err)
			done <- end{at, err, late}
		}()
	}

	// Every worker reports by warmupEnd: warm-up runs under that deadline.
	// A worker whose TCP connection never opened by then, such as one whose
	// SYN a lossy network keeps dropping, is left out and the rest measure.
	// A slow uplink can also run out of time finishing upload warm-up after
	// both initial probes succeeded. Leave that worker out too. Errors during
	// the initial probes and failures other than timeouts still end the run.
	active := make([]*worker, 0, cfg.connections)
	var stalled error
	for range cfg.connections {
		r := <-ready
		switch {
		case r.err == nil:
			active = append(active, r.w)
		case errors.Is(r.err, errConnectTimeout) && (!r.w.dialed.Load() || r.w.sizing):
			stalled = r.err
		default:
			return result{}, r.err
		}
	}
	if len(active) == 0 {
		return result{}, stalled
	}
	// From here on only the connections that are measuring count.
	workers = active
	connections := len(workers)

	confirmed := func() (n int64) {
		for _, w := range workers {
			n += w.bytes.Load()
		}
		return n
	}
	// Uploads count what the server's TCP acknowledged during the window,
	// where the kernel says, so a slow last answer cannot stretch the clock.
	var socket *socketCount
	if dir == upload && (cfg.test == nil || !cfg.test.confirmedOnly) && !viaProxy(cfg) {
		socket = newSocketCount(workers, strings.HasPrefix(cfg.url, "https://"))
	}
	total := func() int64 {
		if n, ok := socket.delivered(); ok {
			return n
		}
		return confirmed()
	}

	started = time.Now()
	socket.start()
	if socket != nil && !socket.ok {
		socket = nil
	}
	closing.kernel = socket != nil
	if cfg.test != nil && cfg.test.opened != nil {
		cfg.test.opened(started)
	}
	close(gate)

	windowClose := started.Add(cfg.window)

	// The kernel count is read when the window closes, on its own clock.
	counted := make(chan windowCount, 1)
	if socket != nil {
		read := socket.delivered
		if cfg.test != nil && cfg.test.read != nil {
			read = func() (int64, bool) {
				n, ok := socket.delivered()
				cfg.test.read(time.Now(), n)
				return n, ok
			}
		}
		windowEnd := time.AfterFunc(cfg.window, func() {
			counted <- closing.close(read)
		})
		defer windowEnd.Stop()
	}
	kernel := func(c windowCount) (result, error) {
		if c.err != nil {
			return result{}, c.err
		}
		if err := closing.uploadError(workers, true); err != nil {
			return result{}, err
		}
		return result{Bytes: c.bytes, Seconds: cfg.window.Seconds(), Mbps: mbps(c.bytes, cfg.window), Connections: connections}, nil
	}

	// The progress callback runs on its own goroutine with the latest rate,
	// so a reader that falls behind cannot hold up this loop. It has
	// returned before run does.
	rates := make(chan float64, 1)
	reported := make(chan struct{})
	go func() {
		defer close(reported)
		for rate := range rates {
			if progress != nil {
				progress(rate)
			}
		}
	}()
	defer func() {
		close(rates)
		<-reported
	}()

	limit := time.NewTimer(cfg.window + cfg.drain + time.Second)
	defer limit.Stop()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	ended := started
	var closed *windowCount
	var cut error // a transfer cut off after the window closed
	for finished := 0; finished < connections; {
		select {
		case c := <-counted:
			if c.ok || c.err != nil {
				return kernel(c)
			}
			closed = &c
		case e := <-done:
			finished++
			if e.err != nil {
				if !e.late {
					return result{}, e.err
				}
				cut = e.err
				continue
			}
			if e.at.After(ended) {
				ended = e.at
			}
		case <-tick.C:
			rate := mbps(total(), time.Since(started))
			if dir == download {
				var ok bool
				if rate, ok = win.rate(total(), time.Now()); !ok {
					continue
				}
			}
			select {
			case <-rates:
			default:
			}
			rates <- rate
		case <-limit.C:
			return result{}, errors.New("speed test timed out")
		}
	}

	if socket != nil {
		if cut != nil || !ended.Before(windowClose) {
			// The window closed before the last worker finished, so its
			// own count is the result.
			if closed == nil {
				c := <-counted
				closed = &c
			}
			if closed.ok {
				return kernel(*closed)
			}
			if cut != nil {
				return result{}, cut
			}
		} else if n, ok := socket.delivered(); ok {
			// Every worker stopped before the window closed. The kernel
			// count holds, over the time the run took.
			if err := closing.uploadError(workers, true); err != nil {
				return result{}, err
			}
			elapsed := ended.Sub(started)
			return result{Bytes: n, Seconds: elapsed.Seconds(), Mbps: mbps(n, elapsed), Connections: connections}, nil
		}
	}

	if dir == upload {
		if err := closing.uploadError(workers, false); err != nil {
			return result{}, err
		}
	}
	bytes := confirmed()

	// Downloads count in one window from the first measured byte. Uploads
	// end when the server confirms the last byte.
	elapsed := ended.Sub(started)
	if dir == download {
		elapsed = cfg.window
	}
	return result{
		Bytes:       bytes,
		Seconds:     elapsed.Seconds(),
		Mbps:        mbps(bytes, elapsed),
		Connections: connections,
	}, nil
}

// uploadError checks the surviving connections after the kernel snapshot or
// after all workers finish. A retired connection contributes its previous
// bytes but cannot carry the run alone.
func (u *uploadClose) uploadError(workers []*worker, kernel bool) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	var reset error
	var unconfirmed bool
	for _, w := range workers {
		if w.reset != nil {
			reset = w.reset
			continue
		}
		// The kernel can count a POST still in flight. Otherwise we
		// need a confirmation on a surviving connection.
		if kernel && w.started.Load() > 0 || !kernel && w.bytes.Load() > 0 {
			return nil
		}
		if !kernel && w.acked > 0 {
			unconfirmed = true
		}
	}
	if reset != nil {
		return reset
	}
	if unconfirmed {
		return errors.New("the speed test service never confirmed an upload")
	}
	return errTooSlow
}

// isUploadReset reports a peer TCP reset during an upload. When the peer
// resets mid-body, net/http's readLoop can close the socket before writeLoop
// finishes writing, surfacing EPIPE or net.ErrClosed.
func isUploadReset(err error) bool {
	return errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) || errors.Is(err, net.ErrClosed)
}

// A worker owns one persistent HTTP/1.1 connection. HTTP/1.1 keeps each
// worker on its own TCP connection with no HTTP/2 flow-control window
// between the payload and the link.
type worker struct {
	client *http.Client
	base   string
	dir    mode
	sizes  []int64
	bytes  atomic.Int64 // measured payload bytes
	reused atomic.Bool  // whether the last request reused the connection
	dialed atomic.Bool  // whether a TCP connection ever opened
	trace  httptrace.ClientTrace
	buf    []byte

	// An upload's acknowledgement does not prove its body arrived. The next
	// request answered on the same connection does, so the bytes wait here
	// until then.
	confirmedAt time.Time
	pending     int64
	acked       int64        // measured upload bytes acknowledged, confirmed or not
	started     atomic.Int64 // measured uploads started
	reset       error        // measured POST reset before the window closed, guarded by uploadClose.mu

	latency  time.Duration // a request on the warm connection
	sizing   bool          // passed the initial probes and entered upload warm-up
	warmSize int64
	warmTime time.Duration

	win *downloadWindow // shared by every download worker of a run

	// Upload accounting from the kernel: the open connections, and what
	// connections closed since the window opened had acknowledged. Go's
	// transport can dial a replacement before it closes the old connection,
	// so more than one can be open.
	socketMu sync.Mutex
	conns    []*countedConn
	counting bool
	retired  uint64
}

// errWindowClosed ends a download whose window closed mid-request.
var errWindowClosed = errors.New("measurement window closed")

var errConnectTimeout = errors.New("speed test connection timed out")

var errTooSlow = errors.New("the connection is too slow to finish an upload in the test window")

// uploadClose orders worker failures against the reading of the upload
// window's count, under one lock. A failure recorded before the read fails
// the run, and the read carries it; one recorded after leaves the count to
// decide. The order the run loop receives them in does not matter.
type uploadClose struct {
	mu     sync.Mutex
	kernel bool // counting via TCP_INFO rather than confirmed requests
	closed bool
	err    error // the first failure before the read
}

type windowCount struct {
	bytes int64
	ok    bool
	err   error
}

// Retire only the connection whose measured upload was reset. Keep it
// in both byte counts, including the kernel's count on socket close.
// A reset after the snapshot must not change the result it captured.
func (u *uploadClose) retire(w *worker, err error) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return false
	}
	w.reset = err
	return true
}

// fail records err and reports whether the window had already closed.
func (u *uploadClose) fail(err error) (late bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if !u.closed && u.err == nil {
		u.err = err
	}
	return u.closed
}

// close closes the window and reads its count. If the kernel count is
// unavailable, leave the window open so drain resets still retire cleanly.
func (u *uploadClose) close(read func() (int64, bool)) windowCount {
	u.mu.Lock()
	defer u.mu.Unlock()
	n, ok := read()
	u.closed = ok
	return windowCount{n, ok, u.err}
}

// downloadWindow is the one window every download connection counts in. It
// opens at the first measured byte on any connection, so the wait for that
// byte is not counted against the link, and like any single window it holds
// no more than the link carried in it, however late a connection starts.
type downloadWindow struct {
	length  time.Duration
	mu      sync.Mutex
	start   time.Time            // zero until the first measured byte
	end     time.Time            // zero until the first measured byte
	timer   *time.Timer          // cuts in-flight requests when end arrives
	stopped bool                 // run ended before the window closed
	cuts    []context.CancelFunc // the requests to cut when it closes
}

func newDownloadWindow(length time.Duration) *downloadWindow {
	return &downloadWindow{length: length}
}

// register adds a worker's request context to be cut when the window closes.
func (d *downloadWindow) register(cut context.CancelFunc) {
	d.mu.Lock()
	d.cuts = append(d.cuts, cut)
	d.mu.Unlock()
}

// closesAt opens the window at now if it is not open yet and returns its end.
func (d *downloadWindow) closesAt(now time.Time) time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.end.IsZero() {
		d.start = now
		d.end = now.Add(d.length)
		if !d.stopped {
			d.timer = time.AfterFunc(d.length, d.cutAll)
		}
	}
	return d.end
}

// rate returns the running download rate once the window has been open
// long enough for a single read not to skew it.
func (d *downloadWindow) rate(bytes int64, now time.Time) (float64, bool) {
	d.mu.Lock()
	start := d.start
	d.mu.Unlock()
	if start.IsZero() {
		return 0, false
	}
	elapsed := min(now.Sub(start), d.length)
	if elapsed < 100*time.Millisecond {
		return 0, false
	}
	return mbps(bytes, elapsed), true
}

// open reports whether the window has not closed yet.
func (d *downloadWindow) open() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.end.IsZero() || time.Now().Before(d.end)
}

// stop cancels the scheduled cut when a run ends before the window closes.
func (d *downloadWindow) stop() {
	d.mu.Lock()
	d.stopped = true
	if d.timer != nil {
		d.timer.Stop()
	}
	d.mu.Unlock()
}

func (d *downloadWindow) cutAll() {
	d.mu.Lock()
	cuts := d.cuts
	d.mu.Unlock()
	for _, cut := range cuts {
		cut()
	}
}

func newWorker(cfg config, dir mode) *worker {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	// Connecting has no timeout of its own: every request carries the
	// warm-up's or the window's deadline, and on a slow link eight parallel
	// handshakes share it.
	transport := &http.Transport{
		Proxy:               cfg.proxy,
		TLSClientConfig:     cfg.tls,
		MaxConnsPerHost:     1,
		MaxIdleConnsPerHost: 1,
		DisableCompression:  true,
		ReadBufferSize:      64 << 10,
		WriteBufferSize:     64 << 10,
		Protocols:           &protocols,
	}
	w := &worker{
		client: &http.Client{
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		base:  cfg.url,
		dir:   dir,
		sizes: downloadSizes,
		win:   newDownloadWindow(cfg.window), // run shares one across its workers
		buf:   make([]byte, 64<<10),
	}
	if dir == upload {
		w.sizes = uploadSizes
	}
	var dialer net.Dialer
	if cfg.test != nil {
		dialer.Control = cfg.test.dialControl
	}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, address)
		tcp, ok := conn.(*net.TCPConn)
		if err != nil || !ok {
			return conn, err
		}
		return w.track(tcp), nil
	}
	w.trace.GotConn = func(info httptrace.GotConnInfo) { w.reused.Store(info.Reused) }
	return w
}

// warm opens the connection and measures its request latency. An upload
// connection also grows its payload until one request takes at least 250 ms
// or reaches 8 MiB.
func (w *worker) warm(ctx context.Context, deadline time.Time) (err error) {
	warm, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	defer func() {
		// Warm-up's own deadline, not a cancelled run.
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			err = errConnectTimeout
		}
	}()

	// The first probe pays for DNS, TCP and TLS; the second is a request on
	// the warm connection.
	if _, err := w.do(warm, probe, 0, false); err != nil {
		return err
	}
	latency, err := w.do(warm, probe, 0, false)
	if err != nil {
		return err
	}
	w.latency = latency
	// Downloads stream the largest payload until the window closes, so a
	// warm-up transfer would only take a slow link's time from the probes
	// of the other connections.
	if w.dir == download {
		return nil
	}
	w.sizing = true
	size := w.sizes[0]
	took, err := w.do(warm, w.dir, size, false)
	if err != nil {
		return err
	}
	for _, next := range w.sizes[1:] {
		if took >= 250*time.Millisecond || next > 8<<20 {
			break
		}
		size = next
		if took, err = w.do(warm, w.dir, size, false); err != nil {
			return err
		}
	}
	w.warmSize, w.warmTime = size, took
	// Let the server take in the warm-up uploads before measuring.
	_, err = w.do(warm, probe, 0, false)
	return err
}

// measure transfers payload from started until the window closes and
// returns when this connection's share of the measurement ended.
func (w *worker) measure(ctx context.Context, started time.Time, cfg config, closing *uploadClose) (time.Time, error) {
	windowEnd := started.Add(cfg.window)
	if w.dir == download {
		// Long streams keep the link busy. The shared window opens at the
		// first measured byte on any connection (receive), and the requests
		// in flight when it closes are cut.
		streams, cancel := context.WithDeadline(ctx, windowEnd.Add(cfg.drain))
		defer cancel()
		w.win.register(cancel)
		for w.win.open() {
			if _, err := w.do(streams, download, downloadSizes[len(downloadSizes)-1], true); err != nil {
				if !w.win.open() {
					break
				}
				// A window that opens within the drain allowance closes
				// before this deadline, so only a late first byte meets it.
				if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
					return time.Time{}, fmt.Errorf("the speed test service took more than %s to send the first byte", cfg.drain)
				}
				return time.Time{}, err
			}
		}
		return time.Now(), nil
	}

	ctx, cancel := context.WithDeadline(ctx, windowEnd.Add(cfg.drain))
	defer cancel()
	size := w.warmSize
	rate := float64(size) / max((w.warmTime-w.latency).Seconds(), 0.001)
	for time.Now().Before(windowEnd) {
		var ok bool
		if size, ok = chooseSize(w.sizes, size, rate, w.latency, time.Until(windowEnd)); !ok {
			break
		}
		w.started.Add(1)
		took, err := w.do(ctx, upload, size, true)
		if err != nil {
			if isUploadReset(err) && ctx.Err() == nil && closing.retire(w, err) {
				if closing.kernel {
					return time.Now(), nil
				}
				return w.confirmedAt, nil
			}
			return time.Time{}, err
		}
		rate = float64(size) / max((took-w.latency).Seconds(), 0.001)
	}
	// The last upload is confirmed by one more request on its connection.
	if _, err := w.do(ctx, probe, 0, false); err != nil {
		return time.Time{}, err
	}
	return time.Now(), nil
}

// chooseSize returns the largest payload expected to take at most a second,
// so the last request ends close to the window, or the smallest payload if
// even that takes longer but still finishes in the time left. It grows at
// most one size past prev, since one quick request says little about the
// link. Request latency is kept out of the size estimate; it stays in the
// measured elapsed time, so it never inflates the reported rate.
func chooseSize(sizes []int64, prev int64, rate float64, latency, left time.Duration) (int64, bool) {
	if float64(sizes[0])/rate+latency.Seconds() > left.Seconds() {
		return 0, false
	}
	budget := rate * max(min(left, time.Second).Seconds()-latency.Seconds(), 0)
	limit := len(sizes) - 1
	if i, ok := slices.BinarySearch(sizes, prev); ok {
		limit = min(i+1, limit)
	}
	for _, size := range slices.Backward(sizes[1 : limit+1]) {
		if float64(size) <= budget {
			return size, true
		}
	}
	return sizes[0], true
}

func (w *worker) do(ctx context.Context, m mode, size int64, measured bool) (time.Duration, error) {
	method, path := http.MethodGet, "/latency"
	var body io.Reader
	switch m {
	case probe:
		// GET /latency, as set above.
	case download:
		path = "/down?bytes=" + strconv.FormatInt(size, 10)
	case upload:
		method, path = http.MethodPost, "/upload"
		body = &zeros{left: size}
	}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, &w.trace), method, w.base+path, body)
	if err != nil {
		return 0, err
	}
	if m == upload {
		req.ContentLength = size
	}
	phase := "warmup"
	if measured {
		phase = "measure"
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Speedtest-Phase", phase)

	begin := time.Now()
	resp, err := w.client.Do(req)
	if err != nil {
		return 0, err
	}
	// The body is read in full below, so closing it reports nothing useful.
	defer func() { _ = resp.Body.Close() }()
	want := http.StatusOK
	if m == probe {
		want = http.StatusNoContent
	}
	if resp.StatusCode != want {
		return 0, fmt.Errorf("unexpected speed test response: %s", resp.Status)
	}
	// This response proves the server received the previous upload, but
	// only if it came over the same connection.
	if w.pending > 0 && w.reused.Load() {
		w.confirmedAt = time.Now()
		w.bytes.Add(w.pending)
	}
	w.pending = 0
	switch m {
	case probe:
		// A 204 has no body to read.
	case download:
		err = w.receive(resp.Body, size, measured)
	case upload:
		err = w.acknowledge(resp.Body, size, measured)
	}
	return time.Since(begin), err
}

// receive reads a download. The first measured byte of the run opens the
// shared window, and bytes that arrive after it closes are never counted.
func (w *worker) receive(body io.Reader, size int64, measured bool) error {
	var got int64
	var end time.Time
	for {
		n, err := body.Read(w.buf)
		if n > 0 {
			if measured {
				now := time.Now()
				if end.IsZero() {
					end = w.win.closesAt(now)
				}
				if !now.Before(end) {
					return errWindowClosed
				}
				w.bytes.Add(int64(n))
			}
			got += int64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	if got != size {
		return errors.New("incomplete test download")
	}
	return nil
}

// acknowledge checks the server accepted the whole upload and holds a
// measured one until the next request on the connection confirms it.
func (w *worker) acknowledge(body io.Reader, size int64, measured bool) error {
	reply, err := io.ReadAll(io.LimitReader(body, 4097))
	if err != nil {
		return err
	}
	var ack struct {
		AcceptedBytes *int64 `json:"acceptedBytes"`
	}
	if len(reply) > 4096 || json.Unmarshal(reply, &ack) != nil {
		return errors.New("invalid upload acknowledgement")
	}
	if ack.AcceptedBytes == nil || *ack.AcceptedBytes != size {
		return errors.New("server did not acknowledge the complete upload")
	}
	if measured {
		w.pending = size
		w.acked += size
	}
	return nil
}

// zeros is an upload body of left zero bytes.
type zeros struct{ left int64 }

func (z *zeros) Read(p []byte) (int, error) {
	if z.left == 0 {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), z.left))
	clear(p[:n])
	z.left -= int64(n)
	return n, nil
}

// countedConn records, as it closes, what the server acknowledged on it,
// so a connection replaced mid-window loses none of its count.
// A connection dialled after the window opened starts from zero, so its
// TLS handshake, about 2 KB, counts as upload: under 0.001% of a gigabit
// window per replacement.
type countedConn struct {
	*net.TCPConn
	w    *worker
	base uint64 // acknowledged before the window opened
}

// track adds tcp to the worker's counted connections.
func (w *worker) track(tcp *net.TCPConn) *countedConn {
	counted := &countedConn{TCPConn: tcp, w: w}
	w.dialed.Store(true)
	w.socketMu.Lock()
	w.conns = append(w.conns, counted)
	w.socketMu.Unlock()
	return counted
}

func (c *countedConn) Close() error {
	w := c.w
	w.socketMu.Lock()
	if i := slices.Index(w.conns, c); i >= 0 {
		if acked, ok := bytesAcked(c.TCPConn); ok && w.counting {
			w.retired += acked - c.base
		}
		w.conns = slices.Delete(w.conns, i, i+1)
	}
	w.socketMu.Unlock()
	return c.TCPConn.Close()
}

// viaProxy reports whether requests to the service go through a proxy,
// whose TCP acknowledgements say nothing about the service.
func viaProxy(cfg config) bool {
	if cfg.proxy == nil {
		return false
	}
	target, err := url.Parse(cfg.url)
	if err != nil {
		return true
	}
	proxy, err := cfg.proxy(&http.Request{URL: target})
	return err != nil || proxy != nil
}

// socketCount reads how many bytes the server's TCP has acknowledged on
// every worker's connections since the window opened.
type socketCount struct {
	workers []*worker
	tls     bool
	ok      bool
}

func newSocketCount(workers []*worker, tls bool) *socketCount {
	return &socketCount{workers: workers, tls: tls}
}

func (s *socketCount) start() {
	if s == nil {
		return
	}
	s.ok = true
	for _, w := range s.workers {
		w.socketMu.Lock()
		if len(w.conns) == 0 {
			s.ok = false
		}
		for _, c := range w.conns {
			acked, ok := bytesAcked(c.TCPConn)
			c.base = acked
			s.ok = s.ok && ok
		}
		w.counting, w.retired = true, 0
		w.socketMu.Unlock()
	}
}

// TLS 1.3 wraps each full 16 KiB record in 22 bytes of framing; the HTTP
// request lines add about 200 bytes per upload, which is not removed.
const tlsRecordPayload, tlsRecordOverhead = 16384, 22

// delivered returns the payload acknowledged since start, or false where
// the kernel cannot say.
func (s *socketCount) delivered() (int64, bool) {
	if s == nil || !s.ok {
		return 0, false
	}
	var n uint64
	for _, w := range s.workers {
		w.socketMu.Lock()
		n += w.retired
		for _, c := range w.conns {
			acked, ok := bytesAcked(c.TCPConn)
			if !ok {
				w.socketMu.Unlock()
				return 0, false
			}
			n += acked - c.base
		}
		w.socketMu.Unlock()
	}
	if s.tls {
		n = n * tlsRecordPayload / (tlsRecordPayload + tlsRecordOverhead)
	}
	return int64(n), true
}
