package utils

import (
	"encoding/base32"
	"io"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"server/settings"

	"golang.org/x/time/rate"
)

var (
	muTrackers     sync.Mutex
	defTrackers    = []string{}
	loadedTrackers []string
	nextLoad       time.Time
)

const (
	trackersURL      = "https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best_ip.txt"
	trackersTimeout  = 5 * time.Second
	trackersRetry    = 10 * time.Minute
	trackersMaxBytes = 256 << 10
)

func SetDefTrackers(trackers []string) {
	muTrackers.Lock()
	defer muTrackers.Unlock()
	defTrackers = trackers
}

func GetTrackerFromFile() []string {
	name := filepath.Join(settings.Path, "trackers.txt")
	buf, err := os.ReadFile(name)
	if err == nil {
		list := strings.Split(string(buf), "\n")
		var ret []string
		for _, l := range list {
			if strings.HasPrefix(l, "udp") || strings.HasPrefix(l, "http") {
				ret = append(ret, l)
			}
		}
		return ret
	}
	return nil
}

// GetDefTrackers never waits for the network: a torrent gets the list as it is
// now, while the published one gets fetched on the side for the next torrent. The
// fetch used to happen right here with no time limit, so an unreachable host held
// up adding every torrent for as long as the system cared to retry.
func GetDefTrackers() []string {
	muTrackers.Lock()
	defer muTrackers.Unlock()
	if len(loadedTrackers) == 0 && time.Now().After(nextLoad) {
		nextLoad = time.Now().Add(trackersRetry)
		go loadNewTracker()
	}
	return append(append([]string(nil), loadedTrackers...), defTrackers...)
}

func loadNewTracker() {
	client := http.Client{Timeout: trackersTimeout}
	resp, err := client.Get(trackersURL)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return
	}
	buf, err := io.ReadAll(io.LimitReader(resp.Body, trackersMaxBytes))
	if err != nil {
		return
	}
	var ret []string
	for _, s := range strings.Split(string(buf), "\n") {
		s = strings.TrimSpace(s)
		if strings.HasPrefix(s, "udp") || strings.HasPrefix(s, "http") {
			ret = append(ret, s)
		}
	}
	muTrackers.Lock()
	defer muTrackers.Unlock()
	loadedTrackers = ret
}

func PeerIDRandom(peer string) string {
	randomBytes := make([]byte, 32)
	_, err := rand.Read(randomBytes)
	if err != nil {
		panic(err)
	}
	return peer + base32.StdEncoding.EncodeToString(randomBytes)[:20-len(peer)]
}

func Limit(i int) *rate.Limiter {
	l := rate.NewLimiter(rate.Inf, 0)
	if i > 0 {
		b := i
		if b < 16*1024 {
			b = 16 * 1024
		}
		l = rate.NewLimiter(rate.Limit(i), b)
	}
	return l
}
