package web

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestLocalOnly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	route := gin.New()
	route.Use(localOnly())
	route.Any("/x", func(c *gin.Context) { c.Status(http.StatusOK) })

	cases := []struct {
		name, host, origin, fetchSite string
		want                          int
	}{
		{"native client", "127.0.0.1:8090", "", "", 200},
		{"localhost name", "localhost:8090", "", "", 200},
		{"ipv6 loopback", "[::1]:8090", "", "", 200},
		{"host without port", "127.0.0.1", "", "", 200},
		{"loopback origin", "127.0.0.1:8090", "http://127.0.0.1:8090", "same-origin", 200},
		{"website origin", "127.0.0.1:8090", "https://evil.example", "", 403},
		{"null origin", "127.0.0.1:8090", "null", "", 403},
		{"cross-site no origin", "127.0.0.1:8090", "", "cross-site", 403},
		{"dns rebinding", "evil.example:8090", "", "", 403},
		{"origin lookalike", "127.0.0.1:8090", "http://127.0.0.1.evil.example", "", 403},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/x", nil)
			req.Host = tc.host
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			if tc.fetchSite != "" {
				req.Header.Set("Sec-Fetch-Site", tc.fetchSite)
			}
			w := httptest.NewRecorder()
			route.ServeHTTP(w, req)
			if w.Code != tc.want {
				t.Fatalf("got %d, want %d", w.Code, tc.want)
			}
		})
	}
}
