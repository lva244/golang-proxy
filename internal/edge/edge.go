// Package edge is the data plane: the server user traffic hits.
//
// Every request walks the same chain of gin handlers. Each step either
// answers and stops the chain (c.Abort), or passes to the next one:
//
//	match → fromLocal → fromShared → stopStampede →fromOrigin
//	  │         │            │            				└ ask the origin, maybe store the reply
//	  │         │            └ L2: Redis, shared by every edge
//	  │         └ L1: this process's memory
//	  └ pick a route by longest prefix; 404 if none
//
// The edge never talks to Postgres. It learns routes and purges from
// Redis (see Sync), so it keeps serving even when the database is down.
package edge

import (
	"log/slog"
	"net/http"
	"sort"
	"sync/atomic"
	"time"

	"crypto/rand"
	"encoding/hex"

	"github.com/gin-gonic/gin"
	"golang.org/x/sync/singleflight"

	"golang-proxy/internal/storage"
)

// Edge serves user traffic. Create it with New.
type Edge struct {
	// Timeout is how long to wait for the origin to start answering.
	// 0 means wait forever.
	//
	// TODO(ex-8): it is not used yet. A hung origin holds the client's
	// connection open forever. Enforce it and answer 504 when it runs out.
	Timeout time.Duration

	local  storage.Cache // L1
	shared storage.Cache // L2
	routes atomic.Pointer[[]storage.Route]
	log    *slog.Logger

	flight singleflight.Group
}

// New returns an edge with no routes. Call SetRoutes or Sync to load them.
func New(local, shared storage.Cache) *Edge {
	e := &Edge{local: local, shared: shared, log: slog.Default()}
	e.SetRoutes(nil)
	return e
}

// Handler returns the HTTP handler for user traffic.
func (e *Edge) Handler() http.Handler {
	r := gin.New()
	r.Use(gin.Logger(), gin.Recovery())

	// TODO(ex-1): add GET /healthz for the load balancer in front of us.
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"routes": len(e.Routes())})
	})

	// TODO(ex-2): add a requestID step in front of the chain.
	r.Use(e.requestID)

	// NoRoute catches every path, because the paths we proxy are only
	// known at run time (they come from the control plane).
	r.NoRoute(e.match, e.fromLocal, e.fromShared, e.stopStampede, e.fromOrigin)
	return r
}

func (e *Edge) requestID(c *gin.Context) {
	id := c.GetHeader("X-Request-ID")

	if id == "" {
		id = newRequestID()
		c.Request.Header.Set("X-Request-ID", id)
	}

	c.Writer.Header().Set("X-Request-ID", id) // Set the response's "X-Request-ID" header = request ID
	c.Next()
}

// New request IDs are 16 random bytes, hex-encoded, with a timestamp prefix for easier debugging.
func newRequestID() string {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return time.Now().Format("20060102-150405.000000")
	}

	return time.Now().Format("20060102-150405.000000") + "-" + hex.EncodeToString(bytes)
}

// SetRoutes replaces the route table. Requests already in flight keep the
// table they started with; new requests see the new one. No lock is
// needed: the whole slice is swapped in one atomic step.
func (e *Edge) SetRoutes(routes []storage.Route) {
	sorted := append([]storage.Route(nil), routes...)
	// Longest prefix first, so "/api/v2" wins over "/api" and "/".
	sort.Slice(sorted, func(i, j int) bool {
		return len(sorted[i].Prefix) > len(sorted[j].Prefix)
	})
	e.routes.Store(&sorted)
}

// Routes returns the current route table, longest prefix first.
func (e *Edge) Routes() []storage.Route {
	return *e.routes.Load()
}

// find returns the most specific route for path.
func (e *Edge) find(path string) (storage.Route, bool) {
	for _, rt := range e.Routes() {
		if rt.Matches(path) {
			return rt, true
		}
	}
	return storage.Route{}, false
}
