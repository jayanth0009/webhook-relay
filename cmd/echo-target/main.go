// Command echo-target is a stand-in for the system webhooks are forwarded to.
// It answers 200 and prints what it received, or answers 500 in fail mode so
// the retry and dead-letter behaviour can be seen.
package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
)

func main() {
	addr := flag.String("addr", ":9100", "address to listen on")
	fail := flag.Bool("fail", false, "answer 500 instead of 200")
	flag.Parse()

	logger := log.New(log.Writer(), "", log.LstdFlags|log.Lmicroseconds)
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if *fail {
			logger.Printf("refused event=%s bytes=%d", r.Header.Get("X-Event-ID"), len(body))
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintln(w, "not today")
			return
		}
		logger.Printf("accepted event=%s source=%s bytes=%d", r.Header.Get("X-Event-ID"), r.Header.Get("X-Source"), len(body))
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})
	logger.Printf("echo target listening on %s (fail=%v)", *addr, *fail)
	if err := http.ListenAndServe(*addr, nil); err != nil {
		logger.Fatal(err)
	}
}
