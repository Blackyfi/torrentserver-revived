package torrstor

import (
	"sync/atomic"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/storage"

	"server/settings"
)

type Piece struct {
	storage.PieceImpl `json:"-"`

	Id     int   `json:"-"`
	Length int64 `json:"-"`

	Size atomic.Int64 `json:"size"`

	Complete atomic.Bool `json:"complete"`
	// Data found on disk at start, not yet checked against the piece hash.
	unverified atomic.Bool
	Accessed   atomic.Int64 `json:"accessed"`

	mPiece *MemPiece  `json:"-"`
	dPiece *DiskPiece `json:"-"`

	cache *Cache `json:"-"`
}

func NewPiece(id int, length int64, cache *Cache) *Piece {
	p := &Piece{
		Id:     id,
		Length: length,
		cache:  cache,
	}

	if !settings.Current().UseDisk {
		p.mPiece = NewMemPiece(p)
	} else {
		p.dPiece = NewDiskPiece(p)
	}
	return p
}

func (p *Piece) WriteAt(b []byte, off int64) (n int, err error) {
	if p.mPiece != nil {
		return p.mPiece.WriteAt(b, off)
	}
	return p.dPiece.WriteAt(b, off)
}

func (p *Piece) ReadAt(b []byte, off int64) (n int, err error) {
	if p.mPiece != nil {
		return p.mPiece.ReadAt(b, off)
	}
	return p.dPiece.ReadAt(b, off)
}

func (p *Piece) MarkComplete() error {
	p.unverified.Store(false)
	p.Complete.Store(true)
	// May be what the prefetch window was waiting for.
	p.cache.signal()
	return nil
}

func (p *Piece) MarkNotComplete() error {
	p.unverified.Store(false)
	p.Complete.Store(false)
	return nil
}

func (p *Piece) Completion() storage.Completion {
	// Ok false makes the library hash the data instead of trusting it.
	return storage.Completion{
		Complete: p.Complete.Load(),
		Ok:       !p.unverified.Load(),
	}
}

// addSize accounts for n more bytes in the piece, which never counts for more
// than its length: a chunk that failed its hash gets written twice.
func (p *Piece) addSize(n int64) {
	for {
		old := p.Size.Load()
		next := old + n
		if next > p.Length {
			next = p.Length
		}
		if p.Size.CompareAndSwap(old, next) {
			p.cache.filled.Add(next - old)
			return
		}
	}
}

func (p *Piece) clearSize() {
	p.cache.filled.Add(-p.Size.Swap(0))
	p.Complete.Store(false)
	p.unverified.Store(false)
}

func (p *Piece) Release() {
	p.free(true)
	if tor := p.cache.torrent.Load(); tor != nil && !p.cache.isClosed.Load() {
		tor.Piece(p.Id).SetPriority(torrent.PiecePriorityNone)
		p.cache.muPrio.Lock()
		delete(p.cache.explicit, p.Id)
		p.cache.muPrio.Unlock()
		tor.Piece(p.Id).UpdateCompletion()
	}
}

// free drops the data. Disk pieces keep their file unless removeFile is set, so
// that a saved torrent's cache survives the torrent being closed.
func (p *Piece) free(removeFile bool) {
	if p.mPiece != nil {
		p.mPiece.Release()
	} else {
		p.dPiece.Release(removeFile)
	}
}
