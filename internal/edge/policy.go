package edge

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"golang-proxy/internal/storage"
)

// Cache policy: what may be cached, under which key, and for how long.
// These are plain functions with no I/O, so they are easy to unit test.

const (
	// maxBody is the largest response we store. Bigger ones still reach
	// the client, they are just not cached.
	maxBody = 1 << 20 // 1 MiB

	// localMaxTTL caps how long L1 keeps an entry. See forLocal.
	localMaxTTL = 10 * time.Second
)

// cacheable reports whether this request may be answered from, or stored
// in, the cache.
func cacheable(r *http.Request, rt storage.Route) bool {
	if rt.CacheTTL <= 0 {
		return false // caching is off for this route
	}
	if r.Method != http.MethodGet {
		return false // POST, PUT, DELETE change state; never replay them
	}
	if r.Header.Get("Authorization") != "" {
		return false // a personal answer must not be served to someone else
	}
	return true
}

// cacheKey names the cache slot for a request: path plus query, as sent.
//
// TODO(ex-4): "/a?x=1&y=2" and "/a?y=2&x=1" are the same resource but get
// two keys, so the origin is asked twice. Normalise the query.
func cacheKey(r *http.Request) string {
	return r.URL.RequestURI()
}

// storable reports whether the origin's response may be kept.
func storable(resp *http.Response) bool {
	if resp.StatusCode != http.StatusOK {
		return false
	}
	if resp.Header.Get("Set-Cookie") != "" {
		return false // one user's session cookie, served to everyone: a classic leak
	}
	cc := strings.ToLower(resp.Header.Get("Cache-Control"))
	if strings.Contains(cc, "no-store") || strings.Contains(cc, "private") {
		return false // the origin said so
	}
	return true
}

// ttl returns how long to keep the response.
// TODO(ex-3): only the route's TTL is used. When the origin sends
// "Cache-Control: max-age=N", keep it for at most N seconds.
func ttl(rt storage.Route, resp *http.Response) time.Duration {
	if rt.CacheTTL <= 0 {
		return 0
	}

	if max, ok := hasMaxAge(resp); ok && max < time.Duration(rt.CacheTTL)*time.Second {
		return max
	}

	return time.Duration(rt.CacheTTL) * time.Second
}

func hasMaxAge(resp *http.Response) (time.Duration, bool) {
	cc := strings.ToLower(resp.Header.Get("Cache-Control"))

	for _, part := range strings.Split(cc, ",") {
		part = strings.TrimSpace(part)

		if v, found := strings.CutPrefix(part, "max-age="); found {
			seconds, err := strconv.ParseUint(strings.TrimSpace(v), 10, 32)

			if err == nil {
				return time.Duration(seconds) * time.Second, true
			}
		}
	}

	return 0, false
}
