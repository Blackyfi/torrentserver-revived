package web

import (
	"net"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
)

// localOnly refuses requests that come through a web browser. The server binds to
// loopback, but a page open in a browser on the same phone can still reach loopback,
// so without this any website could add torrents, change settings or shut the server
// down. The app and the player are native clients and don't send these headers.
func localOnly() gin.HandlerFunc {
	return func(c *gin.Context) {
		if !isLoopbackHost(c.Request.Host) || isBrowserCrossSite(c.Request) {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		c.Next()
	}
}

// isLoopbackHost catches DNS rebinding, where a site's own name resolves to 127.0.0.1.
func isLoopbackHost(hostPort string) bool {
	host, _, err := net.SplitHostPort(hostPort)
	if err != nil {
		host = hostPort
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}

func isBrowserCrossSite(r *http.Request) bool {
	switch r.Header.Get("Sec-Fetch-Site") {
	case "cross-site", "same-site":
		return true
	}
	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}
	scheme, rest, found := strings.Cut(origin, "://")
	if !found || (scheme != "http" && scheme != "https") {
		return true
	}
	return !isLoopbackHost(rest)
}
