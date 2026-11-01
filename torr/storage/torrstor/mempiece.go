package torrstor

import (
	"io"
	"sync"
)

type MemPiece struct {
	piece *Piece

	buffer []byte
	mu     sync.RWMutex
}

func NewMemPiece(p *Piece) *MemPiece {
	return &MemPiece{piece: p}
}

func (p *MemPiece) WriteAt(b []byte, off int64) (n int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.buffer == nil {
		p.buffer = p.piece.cache.getBuffer(p.piece.cache.pieceLength)
		p.piece.cache.held.Add(int64(len(p.buffer)))
		p.piece.cache.signal()
	}
	n = copy(p.buffer[off:], b[:])
	p.piece.addSize(int64(n))
	p.piece.Accessed.Store(now())
	return
}

func (p *MemPiece) ReadAt(b []byte, off int64) (n int, err error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if off < 0 || off >= int64(len(p.buffer)) {
		return 0, io.EOF
	}
	n = copy(b, p.buffer[off:])
	p.piece.Accessed.Store(now())
	if int64(len(b))+off >= p.piece.Size.Load() {
		p.piece.cache.signal()
	}
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

func (p *MemPiece) Release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.buffer != nil {
		p.piece.cache.held.Add(-int64(len(p.buffer)))
		p.piece.cache.putBuffer(p.buffer)
		p.buffer = nil
	}
	p.piece.clearSize()
}
