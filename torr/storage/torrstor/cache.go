package torrstor

import (
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"

	"server/log"
	"server/settings"
	"server/torr/storage/state"
	"server/torr/utils"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

const (
	// Files up to this size are treated as items of a set read one after the
	// other (images, subtitles), as opposed to a video that is read on its own.
	smallFileMax = 16 << 20
	// Upper bound of what is fetched ahead of the file being read in such a set.
	prefetchMax = 32 << 20
	// How many released piece buffers are kept for reuse. Reusing them keeps
	// the GC from seeing a piece-sized allocation for every piece downloaded.
	freeBuffers = 8
)

type Cache struct {
	storage.TorrentImpl
	storage *Storage

	capacity atomic.Int64
	// Sum of Piece.Size, what is reported as the cache fill.
	filled atomic.Int64
	// Bytes actually resident: a memory piece holds a whole buffer as soon as
	// its first chunk arrives. This is what eviction works against.
	held atomic.Int64
	hash metainfo.Hash

	pieceLength int64
	pieceCount  int

	// Set by Init, never changes afterwards.
	pieces []*Piece

	readers   map[*Reader]struct{}
	muReaders sync.Mutex

	isClosed atomic.Bool
	torrent  atomic.Pointer[torrent.Torrent]

	// Eviction and priority updates run on one goroutine, woken through here.
	wake chan struct{}
	done chan struct{}

	buffers chan []byte

	muPrio   sync.Mutex
	explicit map[int]piecePrio // priorities this cache has set
	prefetch Range             // piece window ahead of the last small file
}

func NewCache(capacity int64, storage *Storage) *Cache {
	ret := &Cache{
		storage:  storage,
		readers:  make(map[*Reader]struct{}),
		wake:     make(chan struct{}, 1),
		done:     make(chan struct{}),
		buffers:  make(chan []byte, freeBuffers),
		explicit: make(map[int]piecePrio),
		prefetch: Range{Start: -1, End: -1},
	}
	ret.capacity.Store(capacity)
	return ret
}

func (c *Cache) Init(info *metainfo.Info, hash metainfo.Hash) {
	log.TLogln("Create cache for:", info.Name, hash.HexString())
	if c.capacity.Load() == 0 {
		c.capacity.Store(info.PieceLength * 4)
	}

	c.pieceLength = info.PieceLength
	c.pieceCount = info.NumPieces()
	c.hash = hash

	if settings.Current().UseDisk {
		name := filepath.Join(settings.Current().TorrentsSavePath, hash.HexString())
		err := os.MkdirAll(name, 0o777)
		if err != nil {
			log.TLogln("Error create dir:", err)
		}
	}

	c.pieces = make([]*Piece, c.pieceCount)
	for i := 0; i < c.pieceCount; i++ {
		c.pieces[i] = NewPiece(i, info.Piece(i).Length(), c)
	}

	go c.maintain()
}

func (c *Cache) SetTorrent(torr *torrent.Torrent) {
	c.torrent.Store(torr)
}

func (c *Cache) Piece(m metainfo.Piece) storage.PieceImpl {
	if i := m.Index(); i >= 0 && i < len(c.pieces) {
		return c.pieces[i]
	}
	return &PieceFake{}
}

func (c *Cache) Close() error {
	if !c.isClosed.CompareAndSwap(false, true) {
		return nil
	}
	log.TLogln("Close cache for:", c.hash)
	close(c.done)

	c.storage.forget(c.hash, c)

	removeFiles := settings.Current().RemoveCacheOnDrop
	for _, p := range c.pieces {
		p.free(removeFiles)
	}
	if removeFiles {
		name := filepath.Join(settings.Current().TorrentsSavePath, c.hash.HexString())
		if name != "" && name != "/" {
			os.Remove(name)
		}
	}

	c.muReaders.Lock()
	c.readers = make(map[*Reader]struct{})
	c.muReaders.Unlock()

	for {
		select {
		case <-c.buffers:
			continue
		default:
		}
		break
	}

	utils.FreeOSMemGC()
	return nil
}

func (c *Cache) readerList() []*Reader {
	c.muReaders.Lock()
	defer c.muReaders.Unlock()
	list := make([]*Reader, 0, len(c.readers))
	for r := range c.readers {
		list = append(list, r)
	}
	return list
}

func (c *Cache) AdjustRA(readahead int64) {
	if c == nil {
		return
	}
	if settings.Current().CacheSize == 0 {
		c.capacity.Store(readahead * 3)
	}
	readers := c.readerList()
	for _, r := range readers {
		r.SetReadahead(readahead)
	}
	if len(readers) > 0 {
		c.signal()
	}
}

// Filled is the cache fill, without the cost of building a whole CacheState.
func (c *Cache) Filled() int64 {
	if c == nil {
		return 0
	}
	return c.filled.Load()
}

func (c *Cache) GetState() *state.CacheState {
	cState := new(state.CacheState)

	piecesState := make(map[int]state.ItemState)
	tor := c.torrent.Load()

	for _, p := range c.pieces {
		if size := p.Size.Load(); size > 0 {
			priority := 0
			if tor != nil && !c.isClosed.Load() {
				priority = int(tor.PieceState(p.Id).Priority)
			}
			piecesState[p.Id] = state.ItemState{
				Id:        p.Id,
				Size:      size,
				Length:    c.pieceLength,
				Completed: p.Complete.Load(),
				Priority:  priority,
			}
		}
	}

	readersState := make([]*state.ReaderState, 0)
	readers := c.readerList()
	inUse := countInUse(readers)
	for _, r := range readers {
		rng := r.piecesRange(inUse)
		readersState = append(readersState, &state.ReaderState{
			Start:  rng.Start,
			End:    rng.End,
			Reader: r.getReaderPiece(),
		})
	}

	cState.Capacity = c.capacity.Load()
	cState.PiecesLength = c.pieceLength
	cState.PiecesCount = c.pieceCount
	cState.Hash = c.hash.HexString()
	cState.Filled = c.filled.Load()
	cState.Pieces = piecesState
	cState.Readers = readersState
	return cState
}

// signal asks the maintenance goroutine for a pass, without ever blocking the
// caller: pieces call this from the peer read path.
func (c *Cache) signal() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Cache) maintain() {
	for {
		select {
		case <-c.done:
			return
		case <-c.wake:
			c.maintainOnce()
		}
	}
}

func (c *Cache) maintainOnce() {
	tor := c.torrent.Load()
	if tor == nil || c.isClosed.Load() {
		return
	}
	ranges := c.activeRanges()
	c.updatePriorities(tor, ranges)
	c.evict(ranges)
}

// activeRanges are the piece windows of the readers in use, merged.
func (c *Cache) activeRanges() []Range {
	readers := c.readerList()
	for _, r := range readers {
		r.checkReader(len(readers))
	}
	inUse := countInUse(readers)
	ranges := make([]Range, 0, len(readers))
	for _, r := range readers {
		if r.isUse.Load() {
			ranges = append(ranges, r.piecesRange(inUse))
		}
	}
	return mergeRange(ranges)
}

func (c *Cache) evict(ranges []Range) {
	capacity := c.capacity.Load()
	if c.held.Load() <= capacity {
		return
	}

	c.muPrio.Lock()
	prefetch := c.prefetch
	c.muPrio.Unlock()

	// Anything no reader wants goes first, what was fetched ahead of the readers
	// goes last. Pieces under the readers themselves stay.
	remove := make([]*Piece, 0)
	ahead := make([]*Piece, 0)
	for id, p := range c.pieces {
		if p.Size.Load() <= 0 || inRanges(ranges, id) || c.isIdInFileBE(ranges, id) {
			continue
		}
		if id >= prefetch.Start && id <= prefetch.End {
			ahead = append(ahead, p)
		} else {
			remove = append(remove, p)
		}
	}
	// Whole pieces before partial ones: dropping a partial piece throws away
	// work that is still under way. Within each, least recently used first.
	byAge := func(list []*Piece) {
		sort.Slice(list, func(i, j int) bool {
			ci, cj := list[i].Complete.Load(), list[j].Complete.Load()
			if ci != cj {
				return ci
			}
			return list[i].Accessed.Load() < list[j].Accessed.Load()
		})
	}
	byAge(remove)
	byAge(ahead)
	for _, p := range append(remove, ahead...) {
		if c.held.Load() <= capacity || c.isClosed.Load() {
			return
		}
		p.Release()
	}
}

func (c *Cache) isIdInFileBE(ranges []Range, id int) bool {
	// keep 8/16 MB
	FileRangeNotDelete := int64(c.pieceLength)
	if FileRangeNotDelete < 8<<20 {
		FileRangeNotDelete = 8 << 20
	}

	for _, rng := range ranges {
		if rng.File == nil {
			continue
		}
		ss := int(rng.File.Offset() / c.pieceLength)
		se := int((rng.File.Offset() + FileRangeNotDelete) / c.pieceLength)

		es := int((rng.File.Offset() + rng.File.Length() - FileRangeNotDelete) / c.pieceLength)
		ee := int((rng.File.Offset() + rng.File.Length()) / c.pieceLength)

		if id >= ss && id < se || id > es && id <= ee {
			return true
		}
	}
	return false
}

// readersWaiting tells whether a reader in use still lacks data up to its file's end.
func (c *Cache) readersWaiting() bool {
	for _, r := range c.readerList() {
		if !r.isUse.Load() {
			continue
		}
		last := r.getPieceNum(r.FileLength() - 1)
		for i := r.getReaderPiece(); i <= last && i < len(c.pieces); i++ {
			if !c.pieces[i].Complete.Load() {
				return true
			}
		}
	}
	return false
}

// piecePrio stands for the library's priority, whose type isn't exported and so
// can't be kept in a map. Ordered like it, from nothing to most urgent.
type piecePrio int

const (
	prioNone piecePrio = iota
	prioNormal
	prioHigh
	prioReadahead
	prioNext
	prioNow
)

func (p piecePrio) set(piece *torrent.Piece) {
	switch p {
	case prioNormal:
		piece.SetPriority(torrent.PiecePriorityNormal)
	case prioHigh:
		piece.SetPriority(torrent.PiecePriorityHigh)
	case prioReadahead:
		piece.SetPriority(torrent.PiecePriorityReadahead)
	case prioNext:
		piece.SetPriority(torrent.PiecePriorityNext)
	case prioNow:
		piece.SetPriority(torrent.PiecePriorityNow)
	default:
		piece.SetPriority(torrent.PiecePriorityNone)
	}
}

// updatePriorities applies the priorities the readers and the prefetch window
// call for, on top of what the library does by itself for a reader's readahead.
// It only touches pieces whose priority has to change: each call takes the
// client lock, and a torrent can have tens of thousands of pieces.
func (c *Cache) updatePriorities(tor *torrent.Torrent, ranges []Range) {
	want := make(map[int]piecePrio)

	c.muPrio.Lock()
	prefetch := c.prefetch
	c.muPrio.Unlock()

	// Requests already queued on a connection get served whatever comes later, so
	// the next file's pieces would get in the way of the one being waited on. Open
	// the window once what's being read has all come in.
	if prefetch.Start >= 0 && !c.readersWaiting() {
		for i := prefetch.Start; i <= prefetch.End && i < len(c.pieces); i++ {
			if !c.pieces[i].Complete.Load() {
				want[i] = prioNormal
			}
		}
	}

	readers := c.readerList()
	inUse := countInUse(readers)
	for _, r := range readers {
		if !r.isUse.Load() {
			continue
		}
		readerPos := r.getReaderPiece()
		if c.isIdInFileBE(ranges, readerPos) {
			continue
		}
		readerRAHPos := r.getReaderRAHPiece()
		end := r.piecesRange(inUse).End
		count := settings.Current().ConnectionsLimit / len(readers) // max concurrent loading blocks
		limit := 0
		for i := readerPos; i < end && i < len(c.pieces) && limit < count; i++ {
			if c.pieces[i].Complete.Load() {
				continue
			}
			var prio piecePrio
			switch {
			case i == readerPos:
				prio = prioNow
			case i == readerPos+1:
				prio = prioNext
			case i <= readerRAHPos:
				prio = prioReadahead
			case i <= readerRAHPos+5:
				prio = prioHigh
			default:
				prio = prioNormal
			}
			if prio > want[i] {
				want[i] = prio
			}
			limit++
		}
	}

	c.muPrio.Lock()
	defer c.muPrio.Unlock()
	for id := range c.explicit {
		if _, ok := want[id]; !ok {
			tor.Piece(id).SetPriority(torrent.PiecePriorityNone)
			delete(c.explicit, id)
		}
	}
	for id, prio := range want {
		if have, ok := c.explicit[id]; !ok || have != prio {
			prio.set(tor.Piece(id))
			c.explicit[id] = prio
		}
	}
}

// setPrefetch fetches ahead of a small file when the files after it are small
// too: a set of images read in order wants the next ones ready, and they sit in
// the next pieces. Reading a video, or a subtitle next to one, fetches nothing
// extra. Only the latest window is kept, so jumping around cancels the previous
// one.
func (c *Cache) setPrefetch(file *torrent.File) {
	window := Range{Start: -1, End: -1}
	if tor := c.torrent.Load(); tor != nil && file.Length() <= smallFileMax {
		budget := c.capacity.Load() / 3
		if budget > prefetchMax {
			budget = prefetchMax
		}
		start := file.Offset() + file.Length()
		end := start
		found := false
		for _, f := range tor.Files() {
			if !found {
				found = f.Offset() == file.Offset() && f.Path() == file.Path()
				continue
			}
			if f.Length() > smallFileMax || end-start >= budget {
				break
			}
			end = f.Offset() + f.Length()
		}
		if end-start > budget {
			end = start + budget
		}
		if end > start {
			window.Start = int(start / c.pieceLength)
			window.End = int((end - 1) / c.pieceLength)
		}
	}
	c.muPrio.Lock()
	c.prefetch = window
	c.muPrio.Unlock()
}

//////////////////
// Reader section
////////

func (c *Cache) NewReader(file *torrent.File) *Reader {
	r := newReader(file, c)
	c.setPrefetch(file)
	c.signal()
	return r
}

func (c *Cache) Readers() int {
	if c == nil {
		return 0
	}
	c.muReaders.Lock()
	defer c.muReaders.Unlock()
	return len(c.readers)
}

func (c *Cache) CloseReader(r *Reader) {
	c.muReaders.Lock()
	delete(c.readers, r)
	c.muReaders.Unlock()
	// The library reader takes the client lock: never call it under muReaders,
	// Close above runs with the client lock held and wants muReaders.
	r.Close()
	c.signal()
}

func (c *Cache) GetCapacity() int64 {
	if c == nil {
		return 0
	}
	return c.capacity.Load()
}

func (c *Cache) getBuffer(size int64) []byte {
	select {
	case b := <-c.buffers:
		if int64(cap(b)) >= size {
			b = b[:size]
			clear(b)
			return b
		}
	default:
	}
	return make([]byte, size)
}

func (c *Cache) putBuffer(b []byte) {
	if c.isClosed.Load() {
		return
	}
	select {
	case c.buffers <- b:
	default:
	}
}

func now() int64 { return time.Now().Unix() }
