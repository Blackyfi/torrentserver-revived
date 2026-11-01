package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
	"golang.org/x/time/rate"

	"server/settings"
	"server/torr"
)

const (
	testFiles   = 8
	testFileLen = 2 << 20
	testPiece   = 1 << 20
	testSeeders = 2
)

// seedSwarm is a small loopback swarm, found through a tracker of its own.
type seedSwarm struct {
	data    []byte
	hash    metainfo.Hash
	tracker string
	clients []*torrent.Client
}

type seedStore struct{ data []byte }

func (m seedStore) OpenTorrent(*metainfo.Info, metainfo.Hash) (storage.TorrentImpl, error) {
	return m, nil
}
func (m seedStore) Close() error { return nil }
func (m seedStore) Piece(p metainfo.Piece) storage.PieceImpl {
	return seedPiece{m.data[p.Offset() : p.Offset()+p.Length()]}
}

type seedPiece struct{ b []byte }

func (p seedPiece) ReadAt(b []byte, off int64) (int, error) {
	if off >= int64(len(p.b)) {
		return 0, io.EOF
	}
	return copy(b, p.b[off:]), nil
}
func (p seedPiece) WriteAt(b []byte, _ int64) (int, error) { return len(b), nil }
func (p seedPiece) MarkComplete() error                    { return nil }
func (p seedPiece) MarkNotComplete() error                 { return nil }
func (p seedPiece) Completion() storage.Completion {
	return storage.Completion{Complete: true, Ok: true}
}

func newSwarm(t *testing.T, mibPerSec float64) *seedSwarm {
	t.Helper()
	data := make([]byte, testFiles*testFileLen)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	info := metainfo.Info{Name: "pack", PieceLength: testPiece}
	for i := 0; i < testFiles; i++ {
		info.Files = append(info.Files, metainfo.FileInfo{Length: testFileLen, Path: []string{fmt.Sprintf("img%04d.jpg", i)}})
	}
	for off := 0; off < len(data); off += testPiece {
		h := sha1.Sum(data[off : off+testPiece])
		info.Pieces = append(info.Pieces, h[:]...)
	}
	ib, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	mi := &metainfo.MetaInfo{InfoBytes: ib}
	s := &seedSwarm{data: data, hash: mi.HashInfoBytes()}
	var peers bytes.Buffer
	for i := 0; i < testSeeders; i++ {
		cfg := torrent.NewDefaultClientConfig()
		cfg.Seed = true
		cfg.DefaultStorage = seedStore{data}
		cfg.NoDHT = true
		cfg.DisablePEX = true
		cfg.DisableUTP = true
		cfg.DisableIPv6 = true
		cfg.NoDefaultPortForwarding = true
		cfg.ListenPort = 0
		cfg.UploadRateLimiter = rate.NewLimiter(rate.Limit(mibPerSec*(1<<20)), 1<<18)
		cl, err := torrent.NewClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		tor, err := cl.AddTorrent(mi)
		if err != nil {
			t.Fatal(err)
		}
		<-tor.GotInfo()
		s.clients = append(s.clients, cl)
		p := cl.LocalPort()
		peers.Write(net.IPv4(127, 0, 0, 1).To4())
		peers.Write([]byte{byte(p >> 8), byte(p)})
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		b, _ := bencode.Marshal(map[string]interface{}{"interval": 60, "peers": peers.String()})
		w.Write(b)
	}))
	s.tracker = "http://" + l.Addr().String() + "/announce"
	t.Cleanup(func() {
		l.Close()
		s.stop()
	})
	return s
}

func (s *seedSwarm) stop() {
	for _, c := range s.clients {
		c.Close()
	}
	s.clients = nil
}

func (s *seedSwarm) magnet() string {
	return "magnet:?xt=urn:btih:" + s.hash.HexString() + "&tr=" + url.QueryEscape(s.tracker)
}

func freePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
}

type engine struct {
	t    *testing.T
	base string
}

func startEngine(t *testing.T, dir string) *engine {
	t.Helper()
	port := freePort(t)
	Start(dir, port, false, false)
	e := &engine{t, "http://127.0.0.1:" + port}
	deadline := time.Now().Add(10 * time.Second)
	for {
		r, err := http.Get(e.base + "/echo")
		if err == nil {
			r.Body.Close()
			return e
		}
		if time.Now().After(deadline) {
			t.Fatal("engine not answering: ", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (e *engine) post(ctx context.Context, path string, body interface{}) (int, []byte, error) {
	b, err := json.Marshal(body)
	if err != nil {
		e.t.Fatal(err)
	}
	req, _ := http.NewRequestWithContext(ctx, "POST", e.base+path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer r.Body.Close()
	out, err := io.ReadAll(r.Body)
	return r.StatusCode, out, err
}

func (e *engine) settings(sets map[string]interface{}) time.Duration {
	e.t.Helper()
	st := time.Now()
	code, body, err := e.post(context.Background(), "/settings", map[string]interface{}{"action": "set", "sets": sets})
	if err != nil || code != 200 {
		e.t.Fatalf("settings: code=%d err=%v body=%s", code, err, body)
	}
	return time.Since(st)
}

func (e *engine) add(magnet string, wait time.Duration) []interface{} {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	code, body, err := e.post(ctx, "/torrents", map[string]interface{}{"action": "add", "link": magnet, "title": "test"})
	if err != nil || code != 200 {
		e.t.Fatalf("add: code=%d err=%v body=%s", code, err, body)
	}
	var st struct {
		FileStats []interface{} `json:"file_stats"`
	}
	if err := json.Unmarshal(body, &st); err != nil {
		e.t.Fatal(err)
	}
	return st.FileStats
}

func (e *engine) read(ctx context.Context, magnet string, idx int) (int, []byte, error) {
	u := fmt.Sprintf("%s/stream/f?link=%s&index=%d&play", e.base, url.QueryEscape(magnet), idx)
	req, _ := http.NewRequestWithContext(ctx, "GET", u, nil)
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	return r.StatusCode, b, err
}

func (e *engine) readOK(s *seedSwarm, magnet string, idx int) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	code, b, err := e.read(ctx, magnet, idx)
	if err != nil || code != 200 {
		e.t.Fatalf("file %d: code=%d err=%v", idx, code, err)
	}
	want := s.data[idx*testFileLen : (idx+1)*testFileLen]
	if !bytes.Equal(b, want) {
		e.t.Fatalf("file %d: wrong bytes (%d read, %d wanted)", idx, len(b), len(want))
	}
}

// Before: a taken port called os.Exit(1), and took the app's process along.
func TestBusyPortLeavesProcessRunning(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	Start(t.TempDir(), strconv.Itoa(l.Addr().(*net.TCPAddr).Port), false, false)
	// Reaching this line at all is the test: the app would call Stop after it.
	Stop()
}

func TestUnusableDatabaseLeavesProcessRunning(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notADir, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	Start(notADir, freePort(t), false, false)
	Stop()
}

// Before: add looped forever on a magnet nobody has metadata for, with no way
// out for the request nor for the goroutine serving it.
func TestAddOfDeadMagnetEnds(t *testing.T) {
	e := startEngine(t, t.TempDir())
	defer Stop()
	e.settings(map[string]interface{}{"DisableDHT": true, "DisableUPNP": true})
	hash := strings.Repeat("ab", 20)
	magnet := "magnet:?xt=urn:btih:" + hash

	// The client gives up.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	st := time.Now()
	if _, _, err := e.post(ctx, "/torrents", map[string]interface{}{"action": "add", "link": magnet}); err == nil {
		t.Fatal("expected the cancelled request to fail")
	}
	if d := time.Since(st); d > 3*time.Second {
		t.Fatalf("cancelled add took %v", d)
	}

	// The torrent gets closed while a request waits on it.
	type result struct {
		code int
		err  error
	}
	done := make(chan result, 1)
	go func() {
		code, _, err := e.post(context.Background(), "/torrents", map[string]interface{}{"action": "add", "link": magnet})
		done <- result{code, err}
	}()
	time.Sleep(300 * time.Millisecond)
	if code, body, err := e.post(context.Background(), "/torrents", map[string]interface{}{"action": "rem", "hash": hash}); err != nil || code != 200 {
		t.Fatalf("rem: code=%d err=%v body=%s", code, err, body)
	}
	select {
	case r := <-done:
		if r.err != nil || r.code != http.StatusGatewayTimeout {
			t.Fatalf("waiting add: code=%d err=%v, wanted 504", r.code, r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("add still waiting after the torrent was removed")
	}
}

func TestStreamFromMemory(t *testing.T) {
	s := newSwarm(t, 4)
	e := startEngine(t, t.TempDir())
	defer Stop()
	push := map[string]interface{}{"CacheSize": 64 << 20, "UseDisk": false, "TorrentsSavePath": "", "RemoveCacheOnDrop": false, "DisableUpload": true, "DisableDHT": true, "DisableUPNP": true}
	e.settings(push)

	// The app pushes the same settings at each start: it must cost nothing, and
	// the fields it doesn't know about must survive.
	if d := e.settings(push); d > time.Second {
		t.Errorf("unchanged settings took %v", d)
	}
	if settings.Current().ReaderReadAHead != 95 {
		t.Errorf("ReaderReadAHead = %d after a partial push", settings.Current().ReaderReadAHead)
	}
	if settings.Current().CacheSize != 64<<20 || !settings.Current().DisableUpload {
		t.Errorf("partial push not applied: %+v", settings.Current())
	}

	magnet := s.magnet()
	if n := len(e.add(magnet, 30*time.Second)); n != testFiles {
		t.Fatalf("add listed %d files", n)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if code, _, err := e.read(ctx, magnet, testFiles); err != nil || code != http.StatusNotFound {
		t.Errorf("index past the end: code=%d err=%v, wanted 404", code, err)
	}

	// A read given up on must let go of its reader even if blocked waiting.
	rctx, rcancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	e.read(rctx, magnet, 6)
	rcancel()
	tor := torr.GetTorrent(s.hash.HexString())
	if tor == nil {
		t.Fatal("torrent gone")
	}
	deadline := time.Now().Add(5 * time.Second)
	for tor.GetCache().Readers() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d readers left after the client went away", tor.GetCache().Readers())
		}
		time.Sleep(20 * time.Millisecond)
	}

	for i := 0; i < testFiles; i++ {
		e.readOK(s, magnet, i)
	}
}

// With no peer left, a restarted engine still knows what the torrent is and
// serves what's on disk, checked against the piece hashes.
func TestRestartWithoutPeers(t *testing.T) {
	s := newSwarm(t, 16)
	dir := t.TempDir()
	push := map[string]interface{}{"CacheSize": 64 << 20, "UseDisk": true, "TorrentsSavePath": filepath.Join(dir, "cache"), "RemoveCacheOnDrop": false, "DisableUpload": true, "DisableDHT": true, "DisableUPNP": true}
	if err := os.MkdirAll(filepath.Join(dir, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	e := startEngine(t, dir)
	e.settings(push)
	magnet := s.magnet()
	// Only what's saved in the database keeps its cache across a restart.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if code, body, err := e.post(ctx, "/torrents", map[string]interface{}{"action": "add", "link": magnet, "title": "test", "save_to_db": true}); err != nil || code != 200 {
		t.Fatalf("add: code=%d err=%v body=%s", code, err, body)
	}
	e.readOK(s, magnet, 0)
	// Saving happens on the side once the metadata is in.
	deadline := time.Now().Add(5 * time.Second)
	for len(settings.ListTorrent()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("torrent not saved")
		}
		time.Sleep(20 * time.Millisecond)
	}
	Stop()
	s.stop()

	e = startEngine(t, dir)
	defer Stop()
	e.settings(push)
	bare := "magnet:?xt=urn:btih:" + s.hash.HexString()
	if n := len(e.add(bare, 10*time.Second)); n != testFiles {
		t.Fatalf("add after restart listed %d files", n)
	}
	e.readOK(s, bare, 0)
}
