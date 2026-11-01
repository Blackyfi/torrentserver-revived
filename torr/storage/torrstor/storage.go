package torrstor

import (
	"sync"

	"server/torr/storage"

	"github.com/anacrolix/torrent/metainfo"
	ts "github.com/anacrolix/torrent/storage"
)

type Storage struct {
	storage.Storage

	caches   map[metainfo.Hash]*Cache
	capacity int64
	mu       sync.Mutex
}

func NewStorage(capacity int64) *Storage {
	stor := new(Storage)
	stor.capacity = capacity
	stor.caches = make(map[metainfo.Hash]*Cache)
	return stor
}

func (s *Storage) OpenTorrent(info *metainfo.Info, infoHash metainfo.Hash) (ts.TorrentImpl, error) {
	ch := NewCache(s.capacity, s)
	ch.Init(info, infoHash)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.caches[infoHash] = ch
	return ch, nil
}

// forget removes a closing cache, unless the torrent was reopened meanwhile.
func (s *Storage) forget(hash metainfo.Hash, c *Cache) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.caches[hash] == c {
		delete(s.caches, hash)
	}
}

func (s *Storage) CloseHash(hash metainfo.Hash) {
	s.mu.Lock()
	ch, ok := s.caches[hash]
	s.mu.Unlock()
	if ok {
		ch.Close()
	}
}

func (s *Storage) Close() error {
	s.mu.Lock()
	list := make([]*Cache, 0, len(s.caches))
	for _, ch := range s.caches {
		list = append(list, ch)
	}
	s.mu.Unlock()
	for _, ch := range list {
		ch.Close()
	}
	return nil
}

func (s *Storage) GetCache(hash metainfo.Hash) *Cache {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.caches[hash]
}
