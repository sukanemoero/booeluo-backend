// Command provider-mock serves providermock (a deterministic local
// OpenRouter-shaped mock) on a LOOPBACK address only, for the C1 mock
// smoke. It refuses non-loopback listen addresses.
//
//	provider-mock -listen 127.0.0.1:55740 [-key-file path]
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/sukanemoero/booeluo-backend/internal/infrastructure/providers/providermock"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:55740", "loopback listen address")
	keyFile := flag.String("key-file", "", "expected bearer key file (optional)")
	rerankDelay := flag.Duration("rerank-delay", 0, "hold every rerank answer this long (tests of the bounded optional rerank)")
	flag.Parse()
	host, _, err := net.SplitHostPort(*listen)
	if ip := net.ParseIP(host); err != nil || ip == nil || !ip.IsLoopback() {
		fmt.Fprintln(os.Stderr, "provider-mock: -listen must be a loopback IP:port")
		os.Exit(2)
	}
	s := &providermock.Server{RerankDelay: *rerankDelay}
	if *keyFile != "" {
		b, err := os.ReadFile(*keyFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "provider-mock: read key file failed")
			os.Exit(1)
		}
		s.Key = strings.TrimSpace(string(b))
	}
	srv := &http.Server{Addr: *listen, Handler: s, ReadHeaderTimeout: 5 * time.Second}
	log.Printf("provider-mock listening on %s", *listen)
	log.Fatal(srv.ListenAndServe())
}
