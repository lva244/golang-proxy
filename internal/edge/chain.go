package edge

import (
	"bytes"
	"context"
	"errors"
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
		// sees anything.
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
		// ErrorHandler runs if the origin fails to answer. We log and answer 502 or 504.
		ErrorHandler: func(_ http.ResponseWriter, _ *http.Request, err error) {
			e.log.Warn("origin request failed", "upstream", rt.Upstream, "err", err)

			status := http.StatusBadGateway
			if errors.Is(err, context.DeadlineExceeded) {
				status = http.StatusGatewayTimeout
			}
			c.AbortWithStatusJSON(status, gin.H{"error": http.StatusText(status)})
		},
	}

	// If the edge has a timeout, wrap the request's context so it is canceled when the deadline expires.
	// The proxy will then call ErrorHandler with context.DeadlineExceeded.
	if e.Timeout > 0 {
		ctx, cancel := context.WithTimeout(c.Request.Context(), e.Timeout)
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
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
