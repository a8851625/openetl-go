// A benchmark-only transparent proxy. It forwards every request to the real
// ClickHouse server; controlled response latency makes backpressure repeatable.
package main

import (
	"flag"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"time"
)

func main() {
	target := flag.String("target", "", "real ClickHouse HTTP URL")
	listen := flag.String("listen", ":18123", "bind")
	delay := flag.Duration("delay", 20*time.Millisecond, "INSERT delay")
	flag.Parse()
	u, err := url.Parse(*target)
	if err != nil || u.Host == "" {
		log.Fatal("target required")
	}
	proxy := httputil.NewSingleHostReverseProxy(u)
	server := &http.Server{Addr: *listen, ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(strings.ToUpper(r.URL.Query().Get("query")), "INSERT") {
			select {
			case <-time.After(*delay):
			case <-r.Context().Done():
				return
			}
		}
		proxy.ServeHTTP(w, r)
	})}
	log.Fatal(server.ListenAndServe())
}
