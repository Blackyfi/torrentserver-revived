package torr

import (
	"net"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"

	"github.com/anacrolix/dht/v2"
	"github.com/anacrolix/torrent"

	"server/log"
	"server/settings"
)

// Where the DHT routing table is kept across restarts. Without it the node has
// to find its way in from the bootstrap hosts every time, and those are names
// that a filtering DNS may well not resolve.
const (
	dhtNodesFile = "dht_nodes.txt"
	dhtNodesMax  = 256
)

func dhtStartingNodes(network string) dht.StartingNodesGetter {
	return func() ([]dht.Addr, error) {
		addrs := loadDhtNodes(network)
		global, err := dht.GlobalBootstrapAddrs(network)
		addrs = append(addrs, global...)
		if len(addrs) > 0 {
			return addrs, nil
		}
		return nil, err
	}
}

func loadDhtNodes(network string) []dht.Addr {
	buf, err := os.ReadFile(filepath.Join(settings.Path, dhtNodesFile))
	if err != nil {
		return nil
	}
	var addrs []dht.Addr
	for _, line := range strings.Split(string(buf), "\n") {
		udp, err := net.ResolveUDPAddr(network, strings.TrimSpace(line))
		if err != nil || udp.IP == nil || udp.Port == 0 {
			continue
		}
		addrs = append(addrs, dht.NewAddr(udp))
	}
	return addrs
}

func saveDhtNodes(client *torrent.Client) {
	if settings.ReadOnly || settings.Path == "" {
		return
	}
	var lines []string
	for _, s := range client.DhtServers() {
		w, ok := s.(torrent.AnacrolixDhtServerWrapper)
		if !ok {
			continue
		}
		for _, ni := range w.Server.Nodes() {
			lines = append(lines, ni.Addr.String())
			if len(lines) >= dhtNodesMax {
				break
			}
		}
	}
	if len(lines) > 0 {
		writeFileAtomic(filepath.Join(settings.Path, dhtNodesFile), []byte(strings.Join(lines, "\n")))
	}
}

// limitMemory tells the Go runtime what it may use, so that the garbage collector
// works harder instead of letting the heap reach twice the cache on a phone. It's
// a soft limit: it doesn't refuse memory, the cache has its own bound.
func limitMemory() {
	limit := int64(96 << 20)
	if !settings.Current().UseDisk {
		limit += settings.Current().CacheSize
	}
	debug.SetMemoryLimit(limit)
	log.TLogln("Memory limit:", limit>>20, "MiB")
}
