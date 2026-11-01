package torr

import (
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/anacrolix/dms/dlna"
	"github.com/anacrolix/missinggo/v2/httptoo"
	mt "server/mimetype"
	sets "server/settings"
)

// markViewed records the file as viewed, the first time only and on the side: it
// ends in a database transaction, and a flash fsync has no business in the path
// of every small read.
func (t *Torrent) markViewed(fileID int) {
	t.muViewed.Lock()
	if t.viewed == nil {
		t.viewed = make(map[int]struct{})
	}
	_, seen := t.viewed[fileID]
	t.viewed[fileID] = struct{}{}
	t.muViewed.Unlock()
	if !seen {
		hash := t.Hash().HexString()
		go sets.SetViewed(&sets.Viewed{Hash: hash, FileIndex: fileID})
	}
}

// Stream serves a file. An error means nothing was sent: the caller, which is
// the one to know how it got here, reports it.
func (t *Torrent) Stream(fileID int, req *http.Request, resp http.ResponseWriter) error {
	if err := t.GotInfoContext(req.Context()); err != nil {
		http.Error(resp, err.Error(), http.StatusServiceUnavailable)
		return err
	}

	files := t.Files()
	if fileID < 0 || fileID >= len(files) {
		err := fmt.Errorf("file with id %v not found", fileID)
		http.Error(resp, err.Error(), http.StatusNotFound)
		return err
	}
	file := files[fileID]

	reader := t.NewReader(file)
	if reader == nil {
		err := errors.New("torrent closed")
		http.Error(resp, err.Error(), http.StatusServiceUnavailable)
		return err
	}
	defer t.CloseReader(reader)
	// When the client goes away, so does what it was waiting for.
	reader.SetContext(req.Context())

	host, port, err := net.SplitHostPort(req.RemoteAddr)
	if sets.Current().EnableDebug {
		if err != nil {
			log.Println("Connect client")
		} else {
			log.Println("Connect client", host, port)
		}
	}

	t.markViewed(fileID)

	resp.Header().Set("Connection", "close")
	etag := hex.EncodeToString([]byte(fmt.Sprintf("%s/%s", t.Hash().HexString(), file.Path())))
	resp.Header().Set("ETag", httptoo.EncodeQuotedString(etag))
	// DLNA headers
	resp.Header().Set("transferMode.dlna.org", "Streaming")
	mime, err := mt.MimeTypeByPath(file.Path())
	if err == nil && mime.IsMedia() {
		resp.Header().Set("content-type", mime.String())
	}
	if req.Header.Get("getContentFeatures.dlna.org") != "" {
		resp.Header().Set("contentFeatures.dlna.org", dlna.ContentFeatures{
			SupportRange:    true,
			SupportTimeSeek: true,
		}.String())
	}

	http.ServeContent(resp, req, file.Path(), time.Unix(t.Timestamp, 0), reader)

	if sets.Current().EnableDebug {
		if err != nil {
			log.Println("Disconnect client")
		} else {
			log.Println("Disconnect client", host, port)
		}
	}
	return nil
}
