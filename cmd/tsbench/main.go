// Command tsbench measures the engine binary (cmd/tsserver) against rate-limited
// seeders on loopback, through the same REST calls the app makes. There is no
// internet access involved, so results exclude peer discovery and network latency.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
	"golang.org/x/time/rate"
)

var (
	engine   = flag.String("engine", "", "path to the tsserver binary")
	workDir  = flag.String("dir", "", "scratch directory")
	files    = flag.Int("files", 40, "number of files in the test torrent")
	fileMB   = flag.Int("filemb", 5, "size of each file in MiB")
	pieceMB  = flag.Int("piecemb", 4, "piece length in MiB")
	seeders  = flag.Int("seeders", 3, "seeder count")
	rateMBps = flag.Float64("rate", 2, "upload limit per seeder in MiB/s")
	scenario = flag.String("scenario", "all", "cold, seq, cancel, restart, video or all")
	cacheMB  = flag.Int("cachemb", 96, "cache size the app would push, in MiB")
	idleSec  = flag.Int("idle", 0, "seconds of idle CPU measurement at the end")
	useDisk  = flag.Bool("disk", false, "use the disk cache")
	realLink = flag.String("magnet", "", "with -scenario real: magnet of a public swarm")
	realFile = flag.Int("index", 0, "with -scenario real: file index to read")
	runs     = flag.Int("runs", 3, "with -scenario real: repetitions")
	maxWait  = flag.Duration("maxwait", 75*time.Second, "with -scenario real: bound for each read")
)

const port = "18690"

var base = "http://127.0.0.1:" + port

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type seedSet struct {
	mi      *metainfo.MetaInfo
	hash    metainfo.Hash
	clients []*torrent.Client
	addrs   []string
}

// memStore serves the test payload to the seeders from one shared buffer.
type memStore struct{ data []byte }

func (m *memStore) OpenTorrent(*metainfo.Info, metainfo.Hash) (storage.TorrentImpl, error) {
	return m, nil
}
func (m *memStore) Close() error { return nil }
func (m *memStore) Piece(p metainfo.Piece) storage.PieceImpl {
	return &memPiece{m.data[p.Offset() : p.Offset()+p.Length()]}
}

type memPiece struct{ b []byte }

func (p *memPiece) ReadAt(b []byte, off int64) (int, error) {
	if off >= int64(len(p.b)) {
		return 0, io.EOF
	}
	return copy(b, p.b[off:]), nil
}
func (p *memPiece) WriteAt(b []byte, off int64) (int, error) { return len(b), nil }
func (p *memPiece) MarkComplete() error                      { return nil }
func (p *memPiece) MarkNotComplete() error                   { return nil }
func (p *memPiece) Completion() storage.Completion {
	return storage.Completion{Complete: true, Ok: true}
}

func makeSeed(dir string) *seedSet {
	data := make([]byte, *files**fileMB<<20)
	_, _ = rand.Read(data)
	info := metainfo.Info{Name: "pack", PieceLength: int64(*pieceMB) << 20}
	for i := 0; i < *files; i++ {
		info.Files = append(info.Files, metainfo.FileInfo{
			Length: int64(*fileMB) << 20,
			Path:   []string{fmt.Sprintf("img%04d.jpg", i)},
		})
	}
	for off := int64(0); off < int64(len(data)); off += info.PieceLength {
		end := off + info.PieceLength
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		h := sha1.Sum(data[off:end])
		info.Pieces = append(info.Pieces, h[:]...)
	}
	ib, err := bencode.Marshal(info)
	must(err)
	mi := &metainfo.MetaInfo{InfoBytes: ib}
	s := &seedSet{mi: mi, hash: mi.HashInfoBytes()}
	store := &memStore{data}
	for i := 0; i < *seeders; i++ {
		cfg := torrent.NewDefaultClientConfig()
		cfg.Seed = true
		cfg.DefaultStorage = store
		cfg.NoDHT = true
		cfg.DisablePEX = true
		cfg.DisableUTP = true
		cfg.DisableIPv6 = true
		cfg.NoDefaultPortForwarding = true
		cfg.ListenPort = 0
		cfg.UploadRateLimiter = rate.NewLimiter(rate.Limit(*rateMBps*(1<<20)), 1<<18)
		cl, err := torrent.NewClient(cfg)
		must(err)
		t, err := cl.AddTorrent(mi)
		must(err)
		<-t.GotInfo()
		s.clients = append(s.clients, cl)
		s.addrs = append(s.addrs, fmt.Sprintf("127.0.0.1:%d", cl.LocalPort()))
	}
	return s
}

// tracker answers every announce with the seeders' addresses.
func (s *seedSet) tracker() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(err)
	var compact bytes.Buffer
	for _, a := range s.addrs {
		h, p, _ := net.SplitHostPort(a)
		pn, _ := strconv.Atoi(p)
		compact.Write(net.ParseIP(h).To4())
		compact.Write([]byte{byte(pn >> 8), byte(pn)})
	}
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := bencode.Marshal(map[string]interface{}{"interval": 60, "peers": compact.String()})
		w.Write(b)
	}))
	return "http://" + l.Addr().String() + "/announce"
}

type proc struct {
	cmd *exec.Cmd
	log *os.File
}

func startEngine(dir string) *proc {
	must(os.MkdirAll(dir, 0o755))
	lf, err := os.OpenFile(filepath.Join(dir, "engine.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	must(err)
	cmd := exec.Command(*engine, "-db", dir, "-port", port)
	cmd.Stdout, cmd.Stderr = lf, lf
	must(cmd.Start())
	return &proc{cmd, lf}
}

func (p *proc) stop() {
	p.cmd.Process.Signal(os.Interrupt)
	done := make(chan struct{})
	go func() { p.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		p.cmd.Process.Kill()
		<-done
	}
	p.log.Close()
}

func (p *proc) statusKB(key string) int64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", p.cmd.Process.Pid))
	if err != nil {
		return 0
	}
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, key+":") {
			f := strings.Fields(l)
			n, _ := strconv.ParseInt(f[1], 10, 64)
			return n
		}
	}
	return 0
}

func (p *proc) cpuTicks() int64 {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p.cmd.Process.Pid))
	if err != nil {
		return 0
	}
	f := strings.Fields(string(b)[strings.LastIndex(string(b), ")")+2:])
	u, _ := strconv.ParseInt(f[11], 10, 64)
	s, _ := strconv.ParseInt(f[12], 10, 64)
	return u + s
}

func waitEcho() time.Duration {
	st := time.Now()
	for time.Since(st) < 60*time.Second {
		r, err := http.Get(base + "/echo")
		if err == nil {
			r.Body.Close()
			if r.StatusCode == 200 {
				return time.Since(st)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	panic("engine did not answer /echo")
}

func post(path, body string, timeout time.Duration) (int, []byte, time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", base+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	st := time.Now()
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, []byte(err.Error()), time.Since(st)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, b, time.Since(st)
}

// pushSettings sends what TorrentServerUtils.applyServerSettings sends.
func pushSettings(dir string) time.Duration {
	save := ""
	if *useDisk {
		save = filepath.Join(dir, "cache")
		must(os.MkdirAll(save, 0o755))
	}
	body := fmt.Sprintf(`{"action":"set","sets":{"CacheSize":%d,"UseDisk":%v,"TorrentsSavePath":%q,"RemoveCacheOnDrop":false,"DisableUpload":true}}`,
		int64(*cacheMB)<<20, *useDisk, save)
	code, _, d := post("/settings", body, 60*time.Second)
	if code != 200 {
		fmt.Println("settings status", code)
	}
	return d
}

func addMagnet(magnet string, save bool) (time.Duration, map[string]interface{}) {
	b, _ := json.Marshal(map[string]interface{}{"action": "add", "link": magnet, "title": "bench", "saveToDb": save, "save_to_db": save})
	code, body, d := post("/torrents", string(b), 120*time.Second)
	var st map[string]interface{}
	json.Unmarshal(body, &st)
	if code != 200 {
		fmt.Println("add status", code, string(body))
	}
	return d, st
}

type readResult struct {
	status      int
	ttfb, total time.Duration
	n           int64
	err         error
}

func readFile(ctx context.Context, magnet string, idx int) readResult {
	u := fmt.Sprintf("%s/stream/img%04d.jpg?link=%s&index=%d&play", base, idx, url.QueryEscape(magnet), idx)
	req, _ := http.NewRequestWithContext(ctx, "GET", u, nil)
	st := time.Now()
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return readResult{err: err, total: time.Since(st)}
	}
	defer r.Body.Close()
	res := readResult{status: r.StatusCode}
	buf := make([]byte, 64<<10)
	for {
		n, err := r.Body.Read(buf)
		if n > 0 && res.n == 0 {
			res.ttfb = time.Since(st)
		}
		res.n += int64(n)
		if err != nil {
			if err != io.EOF {
				res.err = err
			}
			break
		}
	}
	res.total = time.Since(st)
	return res
}

func cacheState(hash string) (filled, capacity int64) {
	code, b, _ := post("/cache", fmt.Sprintf(`{"action":"get","hash":%q}`, hash), 5*time.Second)
	if code != 200 {
		return
	}
	var v struct {
		Filled   int64
		Capacity int64
	}
	json.Unmarshal(b, &v)
	return v.Filled, v.Capacity
}

func torrentGet(hash string) map[string]interface{} {
	_, b, _ := post("/torrents", fmt.Sprintf(`{"action":"get","hash":%q}`, hash), 5*time.Second)
	var v map[string]interface{}
	json.Unmarshal(b, &v)
	return v
}

func ms(d time.Duration) string { return fmt.Sprintf("%.0fms", float64(d)/float64(time.Millisecond)) }

func main() {
	flag.Parse()
	must(os.MkdirAll(*workDir, 0o755))
	if *scenario == "real" {
		runReal()
		return
	}
	seed := makeSeed(*workDir)
	defer func() {
		for _, c := range seed.clients {
			c.Close()
		}
	}()
	tr := seed.tracker()
	magnet := fmt.Sprintf("magnet:?xt=urn:btih:%s&tr=%s", seed.hash.HexString(), url.QueryEscape(tr))
	hash := seed.hash.HexString()
	fmt.Printf("# files=%d filemb=%d piecemb=%d seeders=%d rate=%.1fMiB/s cache=%dMiB disk=%v\n",
		*files, *fileMB, *pieceMB, *seeders, *rateMBps, *cacheMB, *useDisk)

	run := func(name string) bool { return *scenario == "all" || *scenario == name }

	if run("cold") {
		for i := 0; i < 3; i++ {
			d := filepath.Join(*workDir, fmt.Sprintf("cold%d", i))
			os.RemoveAll(d)
			p := startEngine(d)
			echo := waitEcho()
			set := pushSettings(d)
			add, st := addMagnet(magnet, false)
			fs, _ := st["file_stats"].([]interface{})
			r := readFile(context.Background(), magnet, *files/2)
			fmt.Printf("cold[%d] echo=%s settings=%s add=%s files=%d read: status=%d ttfb=%s total=%s bytes=%d err=%v sum=%s\n",
				i, ms(echo), ms(set), ms(add), len(fs), r.status, ms(r.ttfb), ms(r.total), r.n, r.err, ms(echo+set+add+r.total))
			p.stop()
		}
	}

	if run("seq") {
		d := filepath.Join(*workDir, "seq")
		os.RemoveAll(d)
		p := startEngine(d)
		waitEcho()
		pushSettings(d)
		addMagnet(magnet, false)
		var sum time.Duration
		var max time.Duration
		var line []string
		count := 16
		if count > *files {
			count = *files
		}
		st := time.Now()
		for i := 0; i < count; i++ {
			r := readFile(context.Background(), magnet, i)
			sum += r.total
			if r.total > max {
				max = r.total
			}
			line = append(line, fmt.Sprintf("%.1f", r.total.Seconds()))
			if r.status != 200 || r.n != int64(*fileMB)<<20 || r.err != nil {
				fmt.Printf("seq read %d bad: %+v\n", i, r)
			}
			time.Sleep(300 * time.Millisecond) // reader dwell
		}
		tg := torrentGet(hash)
		filled, capa := cacheState(hash)
		fmt.Printf("seq files=%d wall=%s sum=%s max=%s per-file(s)=%s\n", count, ms(time.Since(st)), ms(sum), ms(max), strings.Join(line, " "))
		fmt.Printf("seq downloaded=%.0fMiB useful=%dMiB hwm=%dKiB rss=%dKiB filled=%dMiB/%dMiB\n",
			toF(tg["bytes_read_useful_data"])/(1<<20), count**fileMB, p.statusKB("VmHWM"), p.statusKB("VmRSS"), filled>>20, capa>>20)
		p.stop()
	}

	if run("cancel") {
		d := filepath.Join(*workDir, "cancel")
		os.RemoveAll(d)
		p := startEngine(d)
		waitEcho()
		pushSettings(d)
		addMagnet(magnet, false)
		// The user flips past several pages: requests start and get cancelled.
		for i := 0; i < 6; i++ {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			readFile(ctx, magnet, i*3)
			cancel()
		}
		target := *files - 1
		r := readFile(context.Background(), magnet, target)
		time.Sleep(2 * time.Second)
		tg := torrentGet(hash)
		fmt.Printf("cancel target read: status=%d ttfb=%s total=%s bytes=%d downloaded=%.0fMiB hwm=%dKiB\n",
			r.status, ms(r.ttfb), ms(r.total), r.n, toF(tg["bytes_read_useful_data"])/(1<<20), p.statusKB("VmHWM"))
		filled, capa := cacheState(hash)
		fmt.Printf("cancel filled=%dMiB/%dMiB\n", filled>>20, capa>>20)
		p.stop()
	}

	if run("restart") {
		d := filepath.Join(*workDir, "restart")
		os.RemoveAll(d)
		p := startEngine(d)
		waitEcho()
		pushSettings(d)
		add, _ := addMagnet(magnet, true)
		time.Sleep(time.Second)
		r := readFile(context.Background(), magnet, 0)
		p.stop()
		fmt.Printf("restart first run add=%s read=%s\n", ms(add), ms(r.total))
		// Seeders disappear for the metadata phase: the restored torrent has to
		// come up from what the engine saved, then the seeders come back.
		p = startEngine(d)
		echo := waitEcho()
		set := pushSettings(d)
		code, b, lst := post("/torrents", `{"action":"list"}`, 10*time.Second)
		add2, st := addMagnet(magnet, false)
		fs, _ := st["file_stats"].([]interface{})
		r = readFile(context.Background(), magnet, 1)
		fmt.Printf("restart second run echo=%s settings=%s list=%d/%s(%dB) add=%s files=%d read: status=%d total=%s err=%v\n",
			ms(echo), ms(set), code, ms(lst), len(b), ms(add2), len(fs), r.status, ms(r.total), r.err)
		p.stop()
	}

	if run("video") {
		d := filepath.Join(*workDir, "video")
		os.RemoveAll(d)
		p := startEngine(d)
		waitEcho()
		pushSettings(d)
		addMagnet(magnet, false)
		// Sustained read across the whole torrent: bounds of the memory cache.
		var peakRSS int64
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(100 * time.Millisecond):
					if v := p.statusKB("VmRSS"); v > peakRSS {
						peakRSS = v
					}
				}
			}
		}()
		st := time.Now()
		var total int64
		for i := 0; i < *files; i++ {
			r := readFile(context.Background(), magnet, i)
			total += r.n
		}
		close(stop)
		filled, capa := cacheState(hash)
		cpu := p.cpuTicks()
		fmt.Printf("video read=%dMiB in %s peakRSS=%dKiB hwm=%dKiB filled=%dMiB/%dMiB cpuTicks=%d\n",
			total>>20, ms(time.Since(st)), peakRSS, p.statusKB("VmHWM"), filled>>20, capa>>20, cpu)
		if *idleSec > 0 {
			time.Sleep(40 * time.Second) // let the torrent expire
			a := p.cpuTicks()
			time.Sleep(time.Duration(*idleSec) * time.Second)
			fmt.Printf("idle %ds cpuTicks=%d threads=%d rss=%dKiB\n", *idleSec, p.cpuTicks()-a, p.statusKB("Threads"), p.statusKB("VmRSS"))
		}
		p.stop()
	}
}

func toF(v interface{}) float64 {
	f, _ := v.(float64)
	return f
}

// runReal times a cold start against a public swarm the way the app drives it.
// Bounded by -maxwait, and only ever reads the one requested file.
func runReal() {
	for i := 0; i < *runs; i++ {
		d := filepath.Join(*workDir, fmt.Sprintf("real%d", i))
		os.RemoveAll(d)
		start := time.Now()
		p := startEngine(d)
		waitEcho()
		pushSettings(d)
		up := time.Since(start)
		hash := ""
		if m := strings.Index(*realLink, "btih:"); m >= 0 {
			hash = strings.ToLower((*realLink)[m+5 : m+45])
		}
		firstPeer := make(chan time.Duration, 1)
		done := make(chan struct{})
		go func() {
			defer close(firstPeer)
			for {
				select {
				case <-done:
					return
				case <-time.After(100 * time.Millisecond):
				}
				if v := toF(torrentGet(hash)["active_peers"]); v > 0 {
					firstPeer <- time.Since(start)
					return
				}
			}
		}()
		ctx, cancel := context.WithTimeout(context.Background(), *maxWait)
		addCh := make(chan time.Duration, 1)
		go func() {
			b, _ := json.Marshal(map[string]interface{}{"action": "add", "link": *realLink, "title": "bench", "save_to_db": false})
			_, _, _ = post("/torrents", string(b), *maxWait)
			addCh <- time.Since(start)
		}()
		var add time.Duration
		select {
		case add = <-addCh:
		case <-ctx.Done():
			add = -1
		}
		r := readFile(ctx, *realLink, *realFile)
		end := time.Since(start)
		cancel()
		tg := torrentGet(hash)
		close(done)
		fp := time.Duration(-1)
		select {
		case v, ok := <-firstPeer:
			if ok {
				fp = v
			}
		default:
		}
		fmt.Printf("real[%d] up=%s firstPeer=%s metadata=%s read: status=%d ttfb=%s bytes=%d err=%v end=%s peers=%v/%v\n",
			i, ms(up), ms(fp), ms(add), r.status, ms(r.ttfb), r.n, r.err, ms(end), tg["active_peers"], tg["total_peers"])
		p.stop()
	}
}
