package torr

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"

	"server/log"
	"server/settings"
	"server/torr/state"
	cacheSt "server/torr/storage/state"
	"server/torr/storage/torrstor"
	"server/torr/utils"
)

const (
	// Give up on a torrent nobody can give the metadata of.
	infoTimeout = 5 * time.Minute
	// How long a torrent read as a set of small files stays open after a read.
	// The reader's dwell on a page is well over the default disconnect timeout,
	// and closing the torrent would throw away its peers and cached pieces.
	smallFileLinger = 2 * time.Minute
	smallFileMax    = 16 << 20
)

// ErrInfoTimeout is what a wait for metadata ends with when no peer provided it.
var ErrInfoTimeout = errors.New("timeout getting torrent info")

type Torrent struct {
	Title  string
	Poster string
	Data   string
	*torrent.TorrentSpec

	// Stat is read and written through State and setState once the torrent is
	// shared with other goroutines.
	Stat      state.TorrentStat
	muStat    sync.RWMutex
	Timestamp int64
	Size      int64

	// Stays set after the torrent is dropped: closed tells whether it's still live.
	*torrent.Torrent
	muTorrent sync.Mutex
	dropOnce  sync.Once

	bt    *BTServer
	cache atomic.Pointer[torrstor.Cache]

	lastTimeSpeed       time.Time
	DownloadSpeed       float64
	UploadSpeed         float64
	BytesReadUsefulData int64
	BytesWrittenData    int64

	PreloadSize    int64
	PreloadedBytes int64

	DurationSeconds float64
	BitRate         string

	expiredTime atomic.Int64

	closed <-chan struct{}

	progressTicker *time.Ticker

	muViewed sync.Mutex
	viewed   map[int]struct{}
}

func NewTorrent(spec *torrent.TorrentSpec, bt *BTServer) (*Torrent, error) {
	// https://github.com/anacrolix/torrent/issues/747
	if bt == nil || bt.Client() == nil {
		return nil, errors.New("BT client not connected")
	}
	switch settings.Current().RetrackersMode {
	case 1:
		spec.Trackers = append(spec.Trackers, [][]string{utils.GetDefTrackers()}...)
	case 2:
		spec.Trackers = nil
	case 3:
		spec.Trackers = [][]string{utils.GetDefTrackers()}
	}

	trackers := utils.GetTrackerFromFile()
	if len(trackers) > 0 {
		spec.Trackers = append(spec.Trackers, [][]string{trackers}...)
	}
	spec.Trackers = dedupeTrackers(spec.Trackers)

	// What an earlier session learned about this torrent: its metadata spares the
	// wait for a peer to send it, its peers the wait for trackers and the DHT.
	if len(spec.InfoBytes) == 0 {
		spec.InfoBytes = loadInfo(spec.InfoHash)
	}

	client := bt.Client()
	if client == nil {
		return nil, errors.New("BT client not connected")
	}
	goTorrent, isNew, err := client.AddTorrentSpec(spec)
	if err != nil {
		return nil, err
	}
	if isNew {
		if peers := loadPeers(spec.InfoHash); len(peers) > 0 {
			goTorrent.AddPeers(peers)
		}
	}

	bt.mu.Lock()
	defer bt.mu.Unlock()
	if tor, ok := bt.torrents[spec.InfoHash]; ok && tor.Torrent == goTorrent {
		return tor, nil
	}

	torr := new(Torrent)
	torr.Torrent = goTorrent
	torr.Stat = state.TorrentAdded
	torr.lastTimeSpeed = time.Now()
	torr.bt = bt
	torr.closed = goTorrent.Closed()
	torr.TorrentSpec = spec
	torr.AddExpiredTime(time.Minute)
	torr.Timestamp = time.Now().Unix()

	go torr.watch()

	bt.torrents[spec.InfoHash] = torr
	return torr, nil
}

func dedupeTrackers(tiers [][]string) [][]string {
	seen := make(map[string]struct{})
	var ret [][]string
	for _, tier := range tiers {
		var kept []string
		for _, tr := range tier {
			if _, ok := seen[tr]; ok || tr == "" {
				continue
			}
			seen[tr] = struct{}{}
			kept = append(kept, tr)
		}
		if len(kept) > 0 {
			ret = append(ret, kept)
		}
	}
	return ret
}

// State is the current status of the torrent.
func (t *Torrent) State() state.TorrentStat {
	t.muStat.RLock()
	defer t.muStat.RUnlock()
	return t.Stat
}

func (t *Torrent) setState(st state.TorrentStat) {
	t.muStat.Lock()
	defer t.muStat.Unlock()
	t.Stat = st
}

// WaitInfo waits for the metadata, up to the time limit.
func (t *Torrent) WaitInfo() bool {
	return t.waitInfo(context.Background()) == nil
}

func (t *Torrent) waitInfo(ctx context.Context) error {
	if t.Torrent == nil {
		return errors.New("torrent not loaded")
	}

	// Close torrent if not info while 5 minutes
	tm := time.NewTimer(infoTimeout)
	defer tm.Stop()

	select {
	case <-t.Torrent.GotInfo():
		if t.cache.Load() == nil {
			cache := t.bt.Storage().GetCache(t.Hash())
			if cache == nil {
				return errors.New("torrent closed")
			}
			cache.SetTorrent(t.Torrent)
			t.cache.Store(cache)
			saveInfo(t.Hash(), t.Torrent.Metainfo().InfoBytes)
		}
		return nil
	case <-t.closed:
		return errors.New("torrent closed")
	case <-ctx.Done():
		return ctx.Err()
	case <-tm.C:
		return ErrInfoTimeout
	}
}

// GotInfo waits for the metadata and closes the torrent if it never comes.
func (t *Torrent) GotInfo() bool {
	return t.GotInfoContext(context.Background()) == nil
}

// GotInfoContext is GotInfo for a request: the wait ends with the request, and
// that leaves the torrent open since other requests may be after it.
func (t *Torrent) GotInfoContext(ctx context.Context) error {
	// log.TLogln("GotInfo state:", t.Stat)
	st := t.State()
	if st == state.TorrentClosed {
		return errors.New("torrent closed")
	}
	// assume we have info in preload state
	// and dont override with TorrentWorking
	if st == state.TorrentPreload {
		return nil
	}
	if st != state.TorrentWorking {
		t.setState(state.TorrentGettingInfo)
	}
	err := t.waitInfo(ctx)
	if err == nil {
		if t.State() != state.TorrentPreload {
			t.setState(state.TorrentWorking)
		}
		t.AddExpiredTime(time.Minute * 5)
		return nil
	}
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		t.Close()
	}
	return err
}

func (t *Torrent) AddExpiredTime(duration time.Duration) {
	t.expiredTime.Store(time.Now().Add(duration).UnixNano())
}

func (t *Torrent) watch() {
	t.progressTicker = time.NewTicker(time.Second)
	defer t.progressTicker.Stop()

	for {
		select {
		case <-t.progressTicker.C:
			t.progressEvent()
		case <-t.closed:
			return
		}
	}
}

func (t *Torrent) progressEvent() {
	if t.expired() {
		if t.TorrentSpec != nil {
			log.TLogln("Torrent close by timeout", t.TorrentSpec.InfoHash.HexString())
		}
		t.bt.RemoveTorrent(t.Hash())
		return
	}

	t.muTorrent.Lock()
	if t.Torrent != nil && t.Torrent.Info() != nil {
		st := t.Torrent.Stats()
		deltaDlBytes := st.BytesRead.Int64() - t.BytesReadUsefulData
		deltaUpBytes := st.BytesWritten.Int64() - t.BytesWrittenData
		deltaTime := time.Since(t.lastTimeSpeed).Seconds()

		t.DownloadSpeed = float64(deltaDlBytes) / deltaTime
		t.UploadSpeed = float64(deltaUpBytes) / deltaTime

		t.BytesReadUsefulData = st.BytesRead.Int64()
		t.BytesWrittenData = st.BytesWritten.Int64()

		t.PreloadedBytes = t.cache.Load().Filled()
	} else {
		t.DownloadSpeed = 0
		t.UploadSpeed = 0
	}
	t.lastTimeSpeed = time.Now()
	t.muTorrent.Unlock()

	t.updateRA()
}

func (t *Torrent) updateRA() {
	t.cache.Load().AdjustRA(torrstor.DefaultReadahead)
}

func (t *Torrent) expired() bool {
	st := t.State()
	return t.cache.Load().Readers() == 0 && t.expiredTime.Load() < time.Now().UnixNano() && (st == state.TorrentWorking || st == state.TorrentClosed)
}

func (t *Torrent) Files() []*torrent.File {
	if t.Torrent != nil && t.Torrent.Info() != nil {
		files := t.Torrent.Files()
		return files
	}
	return nil
}

func (t *Torrent) Hash() metainfo.Hash {
	if t.TorrentSpec != nil {
		return t.TorrentSpec.InfoHash
	}
	if t.Torrent != nil {
		return t.Torrent.InfoHash()
	}
	return [20]byte{}
}

func (t *Torrent) Length() int64 {
	if t.Info() == nil {
		return 0
	}
	return t.Torrent.Length()
}

func (t *Torrent) NewReader(file *torrent.File) *torrstor.Reader {
	cache := t.cache.Load()
	if t.State() == state.TorrentClosed || cache == nil {
		return nil
	}
	return cache.NewReader(file)
}

func (t *Torrent) CloseReader(reader *torrstor.Reader) {
	t.cache.Load().CloseReader(reader)
	linger := time.Second * time.Duration(settings.Current().TorrentDisconnectTimeout)
	if reader.FileLength() <= smallFileMax && linger < smallFileLinger {
		linger = smallFileLinger
	}
	t.AddExpiredTime(linger)
}

func (t *Torrent) GetCache() *torrstor.Cache {
	return t.cache.Load()
}

func (t *Torrent) drop() {
	if t.Torrent == nil {
		return
	}
	t.dropOnce.Do(func() {
		savePeers(t.Hash(), t.Torrent)
		t.Torrent.Drop()
	})
}

func (t *Torrent) Close() bool {
	if t.cache.Load().Readers() > 0 {
		return false
	}
	t.setState(state.TorrentClosed)

	if t.bt != nil {
		t.bt.mu.Lock()
		if t.bt.torrents[t.Hash()] == t {
			delete(t.bt.torrents, t.Hash())
		}
		t.bt.mu.Unlock()
	}

	t.drop()
	return true
}

// IsClosed tells whether the torrent was dropped from the client.
func (t *Torrent) IsClosed() bool {
	if t.closed == nil {
		return false
	}
	select {
	case <-t.closed:
		return true
	default:
		return false
	}
}

// Meta is the torrent's user-facing metadata.
func (t *Torrent) Meta() (title, poster, data string) {
	t.muTorrent.Lock()
	defer t.muTorrent.Unlock()
	return t.Title, t.Poster, t.Data
}

// SetDefaultTitle gives the torrent a title if it has none, after the metadata
// came in. It competes with Status, which handlers call all the time.
func (t *Torrent) SetDefaultTitle(title func() string) {
	t.muTorrent.Lock()
	defer t.muTorrent.Unlock()
	if t.Title == "" {
		t.Title = title()
	}
}

func (t *Torrent) Status() *state.TorrentStatus {
	t.muTorrent.Lock()
	defer t.muTorrent.Unlock()

	st := new(state.TorrentStatus)

	st.Stat = t.State()
	st.StatString = st.Stat.String()
	st.Title = t.Title
	st.Poster = t.Poster
	st.Data = t.Data
	st.Timestamp = t.Timestamp
	st.TorrentSize = t.Size
	st.BitRate = t.BitRate
	st.DurationSeconds = t.DurationSeconds

	if t.TorrentSpec != nil {
		st.Hash = t.TorrentSpec.InfoHash.HexString()
	}
	if t.Torrent != nil {
		st.Name = t.Torrent.Name()
		st.Hash = t.Torrent.InfoHash().HexString()
		st.LoadedSize = t.Torrent.BytesCompleted()

		st.PreloadedBytes = t.PreloadedBytes
		st.PreloadSize = t.PreloadSize
		st.DownloadSpeed = t.DownloadSpeed
		st.UploadSpeed = t.UploadSpeed

		tst := t.Torrent.Stats()
		st.BytesWritten = tst.BytesWritten.Int64()
		st.BytesWrittenData = tst.BytesWrittenData.Int64()
		st.BytesRead = tst.BytesRead.Int64()
		st.BytesReadData = tst.BytesReadData.Int64()
		st.BytesReadUsefulData = tst.BytesReadUsefulData.Int64()
		st.ChunksWritten = tst.ChunksWritten.Int64()
		st.ChunksRead = tst.ChunksRead.Int64()
		st.ChunksReadUseful = tst.ChunksReadUseful.Int64()
		st.ChunksReadWasted = tst.ChunksReadWasted.Int64()
		st.PiecesDirtiedGood = tst.PiecesDirtiedGood.Int64()
		st.PiecesDirtiedBad = tst.PiecesDirtiedBad.Int64()
		st.TotalPeers = tst.TotalPeers
		st.PendingPeers = tst.PendingPeers
		st.ActivePeers = tst.ActivePeers
		st.ConnectedSeeders = tst.ConnectedSeeders
		st.HalfOpenPeers = tst.HalfOpenPeers
		st.Trackers = flattenStringArray(t.TorrentSpec.Trackers)

		if t.Torrent.Info() != nil {
			st.TorrentSize = t.Torrent.Length()

			files := t.Files()
			for i, f := range files {
				st.FileStats = append(st.FileStats, &state.TorrentFileStat{
					Id:     i,
					Path:   f.Path(),
					Length: f.Length(),
				})
			}
		}
	}

	return st
}

func (t *Torrent) CacheState() *cacheSt.CacheState {
	cache := t.cache.Load()
	if t.Torrent != nil && cache != nil {
		st := cache.GetState()
		st.Torrent = t.Status()
		return st
	}
	return nil
}

func flattenStringArray(arr [][]string) []string {
	var result []string
	for _, subArray := range arr {
		result = append(result, subArray...)
	}
	return result
}
