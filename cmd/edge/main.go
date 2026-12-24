// edge runs the data plane: the reverse proxy that users hit.
//
//	go run ./cmd/edge                 # :8080
//	go run ./cmd/edge -addr :8081     # a second edge, same Redis
//
// -url is where clients reach this edge. It is only shown in the admin UI,
// and defaults to http://localhost plus the port of -addr. Behind Docker
// or a load balancer that guess is wrong, so pass it.
//
// An edge needs only Redis (REDIS_ADDR, default localhost:6379). It never
// opens the database: routes arrive from the control plane via internal/bus.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"

	"golang-proxy/internal/bus"
	"golang-proxy/internal/edge"
	"golang-proxy/internal/storage/memory"
	"golang-proxy/internal/storage/rediscache"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	url := flag.String("url", "", "public URL shown in the admin UI (default http://localhost<addr port>)")
	flag.Parse()
	if *url == "" {
		_, port, _ := net.SplitHostPort(*addr)
		*url = "http://localhost:" + port
	}

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()

	// L1 lives in this process; L2 is shared by every edge.
	e := edge.New(memory.NewCache(), rediscache.New(rdb))
	e.Timeout = 10 * time.Second

	ctx := context.Background()
	b := bus.New(rdb)
	go e.Sync(ctx, b, 30*time.Second)
	go e.Heartbeat(ctx, b, *url, 2*time.Second)

	// TODO(ex-9): Ctrl+C kills in-flight requests mid-response. Catch
	// SIGINT/SIGTERM with signal.NotifyContext, then call srv.Shutdown
	// with a deadline so open requests can finish.
	srv := &http.Server{Addr: *addr, Handler: e.Handler()}
	log.Printf("edge on %s", *addr)
	log.Fatal(srv.ListenAndServe())
}
