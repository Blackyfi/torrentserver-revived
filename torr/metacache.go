package torr

import (
	"bytes"
	"crypto/sha1"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"

	"server/log"
	"server/settings"
)

// The metadata and some peers of the torrents opened lately are kept next to the
// database. A magnet otherwise starts from nothing every time, and that's the
// first several seconds of every read after the server restarted, which the app
// does for each playback.
const (
	metaDirName   = "metacache"
	metaMaxFiles  = 256
	metaMaxBytes  = 128 << 20
	peersMaxSaved = 64
)

func metaPath(hash metainfo.Hash, ext string) string {
	return filepath.Join(settings.Path, metaDirName, hash.HexString()+ext)
}

// loadInfo returns the saved metadata, or nil if there is none that matches.
func loadInfo(hash metainfo.Hash) []byte {
	buf, err := os.ReadFile(metaPath(hash, ".info"))
	if err != nil {
		return nil
	}
	sum := sha1.Sum(buf)
	if !bytes.Equal(sum[:], hash[:]) {
		os.Remove(metaPath(hash, ".info"))
		return nil
	}
	return buf
}

func saveInfo(hash metainfo.Hash, info []byte) {
	if len(info) == 0 || settings.ReadOnly || settings.Path == "" {
		return
	}
	path := metaPath(hash, ".info")
	if _, err := os.Stat(path); err == nil {
		return
	}
	if !writeFileAtomic(path, info) {
		return
	}
	pruneMeta()
}

func loadPeers(hash metainfo.Hash) []torrent.Peer {
	buf, err := os.ReadFile(metaPath(hash, ".peers"))
	if err != nil {
		return nil
	}
	var peers []torrent.Peer
	for _, line := range strings.Split(string(buf), "\n") {
		host, portStr, err := net.SplitHostPort(strings.TrimSpace(line))
		if err != nil {
			continue
		}
		ip := net.ParseIP(host)
		port, err := strconv.Atoi(portStr)
		if ip == nil || err != nil || port <= 0 || port > 65535 {
			continue
		}
		peers = append(peers, torrent.Peer{IP: ip, Port: port})
		if len(peers) >= peersMaxSaved {
			break
		}
	}
	return peers
}

// savePeers keeps peers worth trying first next time.
func savePeers(hash metainfo.Hash, t *torrent.Torrent) {
	if settings.ReadOnly || settings.Path == "" || t.Info() == nil {
		return
	}
	var lines []string
	seen := make(map[string]struct{})
	add := func(ip net.IP, port int) {
		if len(ip) == 0 || port <= 0 || len(lines) >= peersMaxSaved {
			return
		}
		addr := net.JoinHostPort(ip.String(), strconv.Itoa(port))
		if _, ok := seen[addr]; !ok {
			seen[addr] = struct{}{}
			lines = append(lines, addr)
		}
	}
	for _, p := range t.KnownSwarm() {
		add(p.IP, p.Port)
	}
	if len(lines) > 0 {
		writeFileAtomic(metaPath(hash, ".peers"), []byte(strings.Join(lines, "\n")))
	}
}

func writeFileAtomic(path string, data []byte) bool {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o777); err != nil {
		log.TLogln("Error create metadata dir:", err)
		return false
	}
	tmp, err := os.CreateTemp(dir, "tmp-*")
	if err != nil {
		log.TLogln("Error save metadata:", err)
		return false
	}
	_, err = tmp.Write(data)
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		os.Remove(tmp.Name())
		log.TLogln("Error save metadata:", err)
		return false
	}
	return true
}

// pruneMeta keeps the directory bounded, dropping the oldest entries first. The
// torrents saved in the database stay: they're the ones meant to come back.
func pruneMeta() {
	dir := filepath.Join(settings.Path, metaDirName)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	keep := make(map[string]struct{})
	for _, db := range settings.ListTorrent() {
		keep[db.InfoHash.HexString()] = struct{}{}
	}
	type item struct {
		name string
		size int64
		mod  int64
	}
	var items []item
	var total int64
	for _, e := range entries {
		hash := strings.SplitN(e.Name(), ".", 2)[0]
		if _, ok := keep[hash]; ok {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		items = append(items, item{e.Name(), info.Size(), info.ModTime().UnixNano()})
		total += info.Size()
	}
	sort.Slice(items, func(i, j int) bool { return items[i].mod < items[j].mod })
	for i := 0; i < len(items) && (len(items)-i > metaMaxFiles || total > metaMaxBytes); i++ {
		os.Remove(filepath.Join(dir, items[i].name))
		total -= items[i].size
	}
}

// removeMeta forgets a torrent the user removed.
func removeMeta(hash metainfo.Hash) {
	os.Remove(metaPath(hash, ".info"))
	os.Remove(metaPath(hash, ".peers"))
}
