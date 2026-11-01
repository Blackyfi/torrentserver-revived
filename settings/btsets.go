package settings

import (
	"encoding/json"
	"sync/atomic"

	"server/log"
)

type BTSets struct {
	// Cache
	CacheSize       int64 // in byte, def 64 MB
	ReaderReadAHead int   // in percent, 5%-100%, [...S__X__E...] [S-E] not clean
	PreloadCache    int   // in percent

	// Disk
	UseDisk           bool
	TorrentsSavePath  string
	RemoveCacheOnDrop bool

	// Torrent
	ForceEncrypt             bool
	RetrackersMode           int  // 0 - don`t add, 1 - add retrackers (def), 2 - remove retrackers 3 - replace retrackers
	TorrentDisconnectTimeout int  // in seconds
	EnableDebug              bool // debug logs

	// DLNA
	EnableDLNA   bool
	FriendlyName string

	// BT Config
	EnableIPv6        bool
	DisableTCP        bool
	DisableUTP        bool
	DisableUPNP       bool
	DisableDHT        bool
	DisablePEX        bool
	DisableUpload     bool
	DownloadRateLimit int // in kb, 0 - inf
	UploadRateLimit   int // in kb, 0 - inf
	ConnectionsLimit  int
	PeersListenPort   int
}

func (v *BTSets) String() string {
	buf, _ := json.Marshal(v)
	return string(buf)
}

// current never changes once published: a change stores a new value. Pieces of
// the engine read it from their own goroutines, while the API replaces it.
var current atomic.Pointer[BTSets]

// Current is what the engine runs with. Don't modify what it returns.
func Current() *BTSets {
	return current.Load()
}

func SetBTSets(sets *BTSets) {
	if ReadOnly {
		return
	}
	// failsafe checks (use defaults)
	if sets.CacheSize == 0 {
		sets.CacheSize = 64 * 1024 * 1024
	}
	if sets.ConnectionsLimit == 0 {
		sets.ConnectionsLimit = 25
	}
	if sets.TorrentDisconnectTimeout == 0 {
		sets.TorrentDisconnectTimeout = 30
	}

	if sets.ReaderReadAHead < 5 {
		sets.ReaderReadAHead = 5
	}
	if sets.ReaderReadAHead > 100 {
		sets.ReaderReadAHead = 100
	}

	if sets.PreloadCache < 0 {
		sets.PreloadCache = 0
	}
	if sets.PreloadCache > 100 {
		sets.PreloadCache = 100
	}

	if sets.TorrentsSavePath == "" {
		sets.UseDisk = false
	}

	buf, err := json.Marshal(sets)
	if err != nil {
		log.TLogln("Error marshal btsets", err)
		return
	}
	// An unchanged value is what the app sends at every start, and it isn't worth
	// a flash write.
	if cur := Current(); cur != nil && cur.String() == string(buf) {
		return
	}
	current.Store(sets)
	tdb.Set("Settings", "BitTorr", buf)
}

// Revision of what's stored under Settings/BitTorr, see loadBTSets.
const btSetsRevision = "2"

func SetDefaultConfig() {
	sets := new(BTSets)
	sets.CacheSize = 64 * 1024 * 1024 // 64 MB
	sets.PreloadCache = 50
	sets.ConnectionsLimit = 25
	sets.RetrackersMode = 1
	sets.TorrentDisconnectTimeout = 30
	sets.ReaderReadAHead = 95 // 95%
	current.Store(sets)
	if !ReadOnly {
		buf, err := json.Marshal(sets)
		if err != nil {
			log.TLogln("Error marshal btsets", err)
			return
		}
		tdb.Set("Settings", "BitTorr", buf)
		tdb.Set("Settings", "BitTorrRevision", []byte(btSetsRevision))
	}
}

func loadBTSets() {
	buf := tdb.Get("Settings", "BitTorr")
	if len(buf) > 0 {
		sets := new(BTSets)
		err := json.Unmarshal(buf, sets)
		if err == nil {
			if sets.ReaderReadAHead < 5 {
				sets.ReaderReadAHead = 5
			}
			fixPartialSets(sets)
			current.Store(sets)
			return
		}
		log.TLogln("Error unmarshal btsets", err)
	}

	SetDefaultConfig()
}

// Clients that sent a partial /settings used to reset all the other fields to
// zero, and that got stored: no default trackers and a reader window of 5% ahead
// instead of 95%. The app has no way to set either, so these values only come
// from there. Put the defaults back, once.
func fixPartialSets(sets *BTSets) {
	if ReadOnly || string(tdb.Get("Settings", "BitTorrRevision")) == btSetsRevision {
		return
	}
	if sets.RetrackersMode == 0 {
		sets.RetrackersMode = 1
	}
	if sets.ReaderReadAHead == 5 {
		sets.ReaderReadAHead = 95
	}
	buf, err := json.Marshal(sets)
	if err != nil {
		log.TLogln("Error marshal btsets", err)
		return
	}
	tdb.Set("Settings", "BitTorr", buf)
	tdb.Set("Settings", "BitTorrRevision", []byte(btSetsRevision))
}
