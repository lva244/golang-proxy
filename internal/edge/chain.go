package edge

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/gin-gonic/gin"

	"golang-proxy/internal/storage"
)

// Keys for values one step leaves in gin.Context for the next steps.
const (
	ctxRoute = "route"
	ctxKey   = "cacheKey" // only set when the request may use the cache
)

// X-Cache values, so a client (or curl -i) can see where an answer came from.
const (
	hitLocal  = "HIT-LOCAL"
	hitShared = "HIT-SHARED"
	miss      = "MISS"   // asked the origin; may now be stored
	bypass    = "BYPASS" // this request is never cached
)

// match picks the route and decides whether the cache applies.
func (e *Edge) match(c *gin.Context) {
	rt, ok := e.find(c.Request.URL.Path)
	if !ok {
		c.AbortWithStatusJSON(http.StatusNotFound, gin.H{"error": "no route for " + c.Request.URL.Path})
		return
	}
	c.Set(ctxRoute, rt)
	if cacheable(c.Request, rt) {
		c.Set(ctxKey, cacheKey(c.Request))
	}
}

// fromLocal answers from this process's memory (L1).
func (e *Edge) fromLocal(c *gin.Context) {
	key, ok := c.Get(ctxKey)
	if !ok {
		return
	}
	entry, hit, _ := e.local.Get(c.Request.Context(), key.(string)) // memory never fails
	if hit {
		write(c, entry, hitLocal)
	}
}

// fromShared answers from Redis (L2) and copies the entry into L1, so the
// next request on this edge skips the network trip.
//
// If Redis is down we log and move on: a broken cache must make the site
// slower, never break it.
func (e *Edge) fromShared(c *gin.Context) {
	key, ok := c.Get(ctxKey)
	if !ok {
		return
	}
	entry, hit, err := e.shared.Get(c.Request.Context(), key.(string))
	if err != nil {
		e.log.Warn("shared cache unavailable, treating as miss", "key", key, "err", err)
		return
	}
	if !hit {
		return
	}
	_ = e.local.Set(c.Request.Context(), key.(string), forLocal(entry))
	write(c, entry, hitShared)
}

// stopStampede ensures that only one request for a given cache key is sent to the origin at a time.
func (e *Edge) stopStampede(c *gin.Context) {
	// If the request is not cacheable, go straight to the origin.
	key, ok := c.Get(ctxKey)
	if !ok {
		c.Next()
		return
	}

	// Reads the key from gin.Context
	k := key.(string)

	ran := false

	// Use singleflight to ensure that only one request for the same key is sent to the origin at a time.
	// If another request for the same key comes in while the first one is still in flight,
	// it will wait for the first one to complete and then use its result.
	e.flight.Do(k, func() (any, error) {
		ran = true
		entry, hit, _ := e.local.Get(c.Request.Context(), k)
		if hit {
			write(c, entry, hitLocal)
			return nil, nil
		}
		c.Next()
		return nil, nil
	})

	// Only the first request for a given key will reach this point.
	if ran {
		return
	}

	entry, hit, _ := e.local.Get(c.Request.Context(), k)
	if hit {
		write(c, entry, hitLocal)
		return
	}

	c.Next()
}

// fromOrigin forwards the request with httputil.ReverseProxy and, on the
// way back, stores the response in both cache levels if policy allows.
func (e *Edge) fromOrigin(c *gin.Context) {
	rt := c.MustGet(ctxRoute).(storage.Route)
	target, err := url.Parse(rt.Upstream)
	if err != nil {
		c.AbortWithStatusJSON(http.StatusBadGateway, gin.H{"error": "bad upstream"})
		return
	}
	key, cacheable := c.Get(ctxKey)

	proxy := &httputil.ReverseProxy{
		// Rewrite builds the outgoing request: point it at the origin and
		// add X-Forwarded-For/-Host/-Proto so the origin knows the real client.
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(target)
			pr.SetXForwarded()
		},
		// ModifyResponse runs after the origin answers, before the client
		// sees anything. If the origin is unreachable it does not run and
		// ReverseProxy answers 502 Bad Gateway by itself.
		ModifyResponse: func(resp *http.Response) error {
			if !cacheable {
				resp.Header.Set("X-Cache", bypass)
				return nil
			}
			resp.Header.Set("X-Cache", miss)
			if d := ttl(rt, resp); d > 0 && storable(resp) {
				e.store(resp, key.(string), d)
			}
			return nil
		},
	}
	proxy.ServeHTTP(c.Writer, c.Request)
}

// store copies the body into both caches and puts an unread copy back on
// resp, so the client still receives it.
func (e *Edge) store(resp *http.Response, key string, ttl time.Duration) {
	// Read one byte past the limit to know whether the body is too big.
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil || len(body) > maxBody {
		// Give back what we read followed by the rest, unchanged.
		resp.Body = readCloser{io.MultiReader(bytes.NewReader(body), resp.Body), resp.Body}
		return
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))

	entry := storage.Entry{
		Status:  resp.StatusCode,
		Header:  resp.Header.Clone(),
		Body:    body,
		Expires: time.Now().Add(ttl),
	}
	ctx := resp.Request.Context()
	if err := e.shared.Set(ctx, key, entry); err != nil {
		e.log.Warn("shared cache unavailable, not stored", "key", key, "err", err)
	}
	_ = e.local.Set(ctx, key, forLocal(entry))
}

// forLocal shortens an entry's life for L1. A purge reaches L1 through
// pub/sub, which can be missed; this cap bounds how stale L1 can get.
func forLocal(e storage.Entry) storage.Entry {
	if limit := time.Now().Add(localMaxTTL); e.Expires.After(limit) {
		e.Expires = limit
	}
	return e
}

// write sends a cached entry to the client and stops the chain.
func write(c *gin.Context, e storage.Entry, source string) {
	for k, v := range e.Header {
		c.Writer.Header()[k] = v
	}
	c.Header("X-Cache", source)
	c.Data(e.Status, e.Header.Get("Content-Type"), e.Body)
	c.Abort()
}

// readCloser joins a Reader with the Closer of the original body.
type readCloser struct {
	io.Reader
	io.Closer
}
