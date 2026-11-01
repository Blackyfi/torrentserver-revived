package torrstor

import (
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"

	"server/log"
	"server/settings"
)

type DiskPiece struct {
	piece *Piece

	name string

	mu sync.RWMutex
}

func NewDiskPiece(p *Piece) *DiskPiece {
	name := filepath.Join(settings.Current().TorrentsSavePath, p.cache.hash.HexString(), strconv.Itoa(p.Id))
	ff, err := os.Stat(name)
	if err == nil {
		// The file reaches its full length as soon as the last chunk of the piece
		// is written, whichever order the chunks came in, so its size proves
		// nothing about the rest being there. Have the library hash it first.
		size := ff.Size()
		if size > p.Length {
			size = p.Length
		}
		p.addSize(size)
		p.cache.held.Add(size)
		p.unverified.Store(size == p.Length)
		p.Accessed.Store(ff.ModTime().Unix())
	}
	return &DiskPiece{piece: p, name: name}
}

func (p *DiskPiece) WriteAt(b []byte, off int64) (n int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// The library panics on a storage write error, which would take the whole
	// app down over a full disk. Report the chunk as written: its piece then
	// fails the hash check and gets downloaded again once there's room, and the
	// reader waits instead of seeing wrong data.
	ff, err := os.OpenFile(p.name, os.O_RDWR|os.O_CREATE, 0o666)
	if err != nil {
		log.TLogln("Error open file:", err)
		p.piece.cache.signal()
		return len(b), nil
	}
	defer ff.Close()
	n, err = ff.WriteAt(b, off)
	if err != nil {
		log.TLogln("Error write file:", err)
		p.piece.cache.signal()
		return len(b), nil
	}

	before := p.piece.Size.Load()
	p.piece.addSize(int64(n))
	p.piece.cache.held.Add(p.piece.Size.Load() - before)
	p.piece.Accessed.Store(now())
	if before == 0 {
		p.piece.cache.signal()
	}
	return n, nil
}

func (p *DiskPiece) ReadAt(b []byte, off int64) (n int, err error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	ff, err := os.OpenFile(p.name, os.O_RDONLY, 0o666)
	if os.IsNotExist(err) {
		return 0, io.EOF
	}
	if err != nil {
		log.TLogln("Error open file:", err)
		return 0, err
	}
	defer ff.Close()

	n, err = ff.ReadAt(b, off)
	if err != nil && err != io.EOF {
		log.TLogln("Error read file:", err)
		return n, err
	}

	p.piece.Accessed.Store(now())
	if int64(len(b))+off >= p.piece.Size.Load() {
		p.piece.cache.signal()
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

// Release forgets the data. Without removeFile the file stays where it is, for
// the next time the torrent opens.
func (p *DiskPiece) Release(removeFile bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.piece.cache.held.Add(-p.piece.Size.Load())
	p.piece.clearSize()

	if removeFile {
		os.Remove(p.name)
	}
}
