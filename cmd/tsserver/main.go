// Command tsserver runs the torrent engine as a standalone process, the way the
// app's service hosts it through the gomobile binding. It exists for local
// measurement and debugging and is not part of the AAR.
package main

import (
	"flag"
	"os"
	"os/signal"
	"syscall"

	server "server"
)

func main() {
	db := flag.String("db", ".", "directory holding config.db")
	port := flag.String("port", "8090", "HTTP port")
	flag.Parse()

	server.Start(*db, *port, false, false)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	server.Stop()
}
