package torrstor

import (
	"context"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"

	"server/log"
	"server/settings"
)

// Data from a file this big reaches the client before its piece is verified. A
// video player recovers from the rare bad block; waiting for a whole piece (up
// to 16 MB and more) before the first byte is what a viewer sees every time.
// Below that size the client may well be an image cache that would keep whatever
// it receives, so it only gets verified data.
const responsiveFileMin = 64 << 20

// DefaultReadahead is how far past the read position a reader asks for.
const DefaultReadahead = 16 << 20

type Reader struct {
	torrent.Reader
	offset    atomic.Int64
	readahead atomic.Int64
	file      *torrent.File

	cache    *Cache
	isClosed atomic.Bool
	ctx      context.Context

	///Preload
	lastAccess atomic.Int64
	isUse      atomic.Bool
	mu         sync.Mutex
}

func newReader(file *torrent.File, cache *Cache) *Reader {
	r := new(Reader)
	r.file = file
	r.ctx = context.Background()
	r.Reader = file.NewReader()
	if file.Length() >= responsiveFileMin {
		r.Reader.SetResponsive()
	}

	r.cache = cache
	r.isUse.Store(true)
	r.lastAccess.Store(time.Now().Unix())
	r.SetReadahead(DefaultReadahead)

	cache.muReaders.Lock()
	cache.readers[r] = struct{}{}
	cache.muReaders.Unlock()
	return r
}

// SetContext makes reads give up when ctx ends. Without it a reader waiting on
// a piece nobody has stays open after its client went away, and keeps that piece
// wanted and the torrent alive.
func (r *Reader) SetContext(ctx context.Context) {
	r.ctx = ctx
}

func (r *Reader) Seek(offset int64, whence int) (n int64, err error) {
	if r.isClosed.Load() {
		return 0, io.EOF
	}
	r.readerOn()
	n, err = r.Reader.Seek(offset, whence)
	if err == nil {
		r.offset.Store(n)
	}
	r.lastAccess.Store(time.Now().Unix())
	return
}

func (r *Reader) Read(p []byte) (n int, err error) {
	err = io.EOF
	if r.isClosed.Load() {
		return
	}
	if r.file.Torrent() != nil && r.file.Torrent().Info() != nil {
		r.readerOn()
		start := r.offset.Load()
		n, err = r.Reader.ReadContext(r.ctx, p)

		// samsung tv fix xvid/divx
		if start == 0 && n >= 192 {
			str := strings.ToLower(string(p[112:116]))
			if str == "xvid" || str == "divx" {
				p[112] = 0x4D // M
				p[113] = 0x50 // P
				p[114] = 0x34 // 4
				p[115] = 0x56 // V
			}
			str = strings.ToLower(string(p[188:192]))
			if str == "xvid" || str == "divx" {
				p[188] = 0x4D // M
				p[189] = 0x50 // P
				p[190] = 0x34 // 4
				p[191] = 0x56 // V
			}
		}

		r.offset.Add(int64(n))
		r.lastAccess.Store(time.Now().Unix())
	} else {
		log.TLogln("Torrent closed and readed")
	}
	return
}

func (r *Reader) SetReadahead(length int64) {
	if r.cache != nil {
		if capacity := r.cache.capacity.Load(); length > capacity {
			length = capacity
		}
	}
	if r.isClosed.Load() {
		return
	}
	if r.readahead.Swap(length) == length {
		return
	}
	if r.isUse.Load() {
		r.Reader.SetReadahead(length)
	}
}

// FileLength is the size of the file being read.
func (r *Reader) FileLength() int64 {
	return r.file.Length()
}

func (r *Reader) Offset() int64 {
	return r.offset.Load()
}

func (r *Reader) Readahead() int64 {
	return r.readahead.Load()
}

func (r *Reader) Close() {
	// file reader close in gotorrent
	// this struct close in cache
	if r.isClosed.Swap(true) {
		return
	}
	if len(r.file.Torrent().Files()) > 0 {
		r.Reader.Close()
	}
}

func countInUse(readers []*Reader) int {
	n := 0
	for _, r := range readers {
		if r.isUse.Load() {
			n++
		}
	}
	return n
}

func (r *Reader) piecesRange(inUse int) Range {
	startOff, endOff := r.getOffsetRange(inUse)
	return Range{r.getPieceNum(startOff), r.getPieceNum(endOff), r.file}
}

func (r *Reader) getReaderPiece() int {
	return r.getPieceNum(r.offset.Load())
}

func (r *Reader) getReaderRAHPiece() int {
	return r.getPieceNum(r.offset.Load() + r.readahead.Load())
}

func (r *Reader) getPieceNum(offset int64) int {
	return int((offset + r.file.Offset()) / r.cache.pieceLength)
}

func (r *Reader) getOffsetRange(readers int) (int64, int64) {
	prc := int64(settings.Current().ReaderReadAHead)
	if readers <= 0 {
		readers = 1
	}
	capacity := r.cache.capacity.Load()
	offset := r.offset.Load()

	beginOffset := offset - (capacity/int64(readers))*(100-prc)/100
	endOffset := offset + (capacity/int64(readers))*prc/100

	if beginOffset < 0 {
		beginOffset = 0
	}

	if endOffset > r.file.Length() {
		endOffset = r.file.Length()
	}
	return beginOffset, endOffset
}

// checkReader parks a reader nobody has read from for a minute while others are
// active, so that it doesn't hold a share of the cache.
func (r *Reader) checkReader(readers int) {
	if time.Now().Unix() > r.lastAccess.Load()+60 && readers > 1 {
		r.readerOff()
	} else {
		r.readerOn()
	}
}

func (r *Reader) readerOn() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.isUse.Load() && !r.isClosed.Load() {
		if pos, err := r.Reader.Seek(0, io.SeekCurrent); err == nil && pos == 0 {
			r.Reader.Seek(r.offset.Load(), io.SeekStart)
		}
		r.Reader.SetReadahead(r.readahead.Load())
		r.isUse.Store(true)
	}
}

func (r *Reader) readerOff() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.isUse.Load() && !r.isClosed.Load() {
		r.Reader.SetReadahead(0)
		r.isUse.Store(false)
		if r.offset.Load() > 0 {
			r.Reader.Seek(0, io.SeekStart)
		}
	}
}
