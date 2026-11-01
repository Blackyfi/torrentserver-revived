package server

import (
	"net"
	"os"
	"path/filepath"
	"strings"

	"server/log"
	"server/settings"
	"server/torr/utils"
	"server/web"
)

func Start(pathdb, port string, roSets, searchWA bool) {
	settings.Path = pathdb
	if !settings.InitSets(roSets, searchWA) {
		return
	}
	if roSets {
		log.TLogln("Enabled Read-only DB mode!")
	}

	// http checks
	if port == "" {
		port = "8090"
	}
	log.TLogln("Check web port", port)
	l, err := net.Listen("tcp", "127.0.0.1:"+port)
	if l != nil {
		l.Close()
	}
	if err != nil {
		// This runs inside the app's process: exiting here would take the app with
		// it. Whoever started the server sees it not answering.
		log.TLogln("Port", port, "not available, server not started:", err)
		settings.CloseDB()
		return
	}
	// Remove old disk caches. Done ahead of the API, for it not to pull files from
	// under a torrent that was just opened.
	cleanCache()
	// set settings http Start web server.
	settings.Port = port
	web.Start()
}

func cleanCache() {
	if !settings.Current().UseDisk || settings.Current().TorrentsSavePath == "/" || settings.Current().TorrentsSavePath == "" {
		return
	}

	dirs, err := os.ReadDir(settings.Current().TorrentsSavePath)
	if err != nil {
		return
	}

	keep := make(map[string]struct{})
	for _, t := range settings.ListTorrent() {
		keep[t.InfoHash.HexString()] = struct{}{}
	}

	log.TLogln("Remove unused cache in dir:", settings.Current().TorrentsSavePath)
	for _, d := range dirs {
		if len(d.Name()) != 40 {
			// Not a hash
			continue
		}

		if !d.IsDir() {
			continue
		}
		// The cache of a torrent saved in the database stays, unless told otherwise.
		if _, saved := keep[d.Name()]; saved && !settings.Current().RemoveCacheOnDrop {
			continue
		}
		log.TLogln("Remove unused cache:", d.Name())
		removeAllFiles(filepath.Join(settings.Current().TorrentsSavePath, d.Name()))
	}
}

func removeAllFiles(path string) {
	files, err := os.ReadDir(path)
	if err != nil {
		return
	}
	for _, f := range files {
		name := filepath.Join(path, f.Name())
		os.Remove(name)
	}
	os.Remove(path)
}

func WaitServer() string {
	err := web.Wait()
	if err != nil {
		return err.Error()
	}
	return ""
}

func Stop() {
	web.Stop()
	settings.CloseDB()
}

func AddTrackers(trackers string) {
	tracks := strings.Split(trackers, ",\n")
	utils.SetDefTrackers(tracks)
}
