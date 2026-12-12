package edge

// Acceptance tests for the exercises in docs/guide.html. Each one is
// skipped until you do that exercise: delete its t.Skip line, make it
// pass, and keep it in your PR. You may add more tests; do not weaken these.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"golang-proxy/internal/storage"
)

func TestHealthz(t *testing.T) {
	o := newOrigin(t, hello)
	e := newEdge(t, storage.Route{Prefix: "/", Upstream: o.URL})

	r := get(t, e.URL+"/healthz")
	var body struct {
		Routes int `json:"routes"`
	}
	if err := json.Unmarshal([]byte(r.body), &body); r.status != http.StatusOK || err != nil {
		t.Fatalf("status %d, body %q: want 200 and JSON", r.status, r.body)
	}
	if body.Routes != 1 {
		t.Fatalf("routes = %d, want 1", body.Routes)
	}
	if o.hits.Load() != 0 {
		t.Fatal("/healthz must be answered by the edge, not proxied")
	}
}

func TestRequestID(t *testing.T) {
	t.Skip("TODO(ex-2): requestID step")

	seen := make(chan string, 2)
	o := newOrigin(t, func(_ http.ResponseWriter, r *http.Request) { seen <- r.Header.Get("X-Request-ID") })
	e := newEdge(t, storage.Route{Prefix: "/", Upstream: o.URL})

	r := get(t, e.URL+"/a")
	id := r.header.Get("X-Request-ID")
	if id == "" || id != <-seen {
		t.Fatalf("client got %q; origin must get the same non-empty ID", id)
	}
	if again := get(t, e.URL+"/a").header.Get("X-Request-ID"); again == id {
		t.Fatal("every request needs a new ID")
	}
	<-seen

	r = get(t, e.URL+"/a", "X-Request-ID", "from-client")
	if r.header.Get("X-Request-ID") != "from-client" || <-seen != "from-client" {
		t.Fatal("an ID sent by the client must be kept")
	}
}

func TestTTLHonorsMaxAge(t *testing.T) {
	t.Skip("TODO(ex-3): honor Cache-Control max-age")

	rt := storage.Route{CacheTTL: 60}
	tests := []struct {
		cacheControl string
		want         time.Duration
	}{
		{"", 60 * time.Second},
		{"max-age=5", 5 * time.Second},
		{"public, max-age=600", 60 * time.Second}, // the route's TTL is the ceiling
		{"max-age=0", 0},
		{"max-age=abc", 60 * time.Second}, // garbage is ignored
	}
	for _, tt := range tests {
		resp := &http.Response{Header: http.Header{}}
		if tt.cacheControl != "" {
			resp.Header.Set("Cache-Control", tt.cacheControl)
		}
		if got := ttl(rt, resp); got != tt.want {
			t.Errorf("Cache-Control %q: ttl = %s, want %s", tt.cacheControl, got, tt.want)
		}
	}
}

func TestCacheKeyIgnoresQueryOrder(t *testing.T) {
	t.Skip("TODO(ex-4): normalise the query in cacheKey")

	key := func(target string) string { return cacheKey(httptest.NewRequest(http.MethodGet, target, nil)) }

	if key("/a?x=1&y=2") != key("/a?y=2&x=1") {
		t.Error("parameter order must not matter")
	}
	if key("/a?x=1") == key("/a?x=2") {
		t.Error("different values must give different keys")
	}
	if key("/a?x=1") == key("/b?x=1") {
		t.Error("different paths must give different keys")
	}
}

func TestOneOriginFetchPerKey(t *testing.T) {
	t.Skip("TODO(ex-5): stop the cache stampede")

	o := newOrigin(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond) // a slow page
		hello(w, r)
	})
	e := newEdge(t, storage.Route{Prefix: "/", Upstream: o.URL, CacheTTL: 60})

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := get(t, e.URL+"/hot"); r.status != http.StatusOK || r.body != "hello /hot" {
				t.Errorf("got %d %q", r.status, r.body)
			}
		}()
	}
	wg.Wait()

	if n := o.hits.Load(); n != 1 {
		t.Fatalf("20 concurrent misses sent %d requests to the origin, want 1", n)
	}
}

func TestOriginTimeout(t *testing.T) {
	t.Skip("TODO(ex-8): enforce Edge.Timeout")

	o := newOrigin(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second): // a hung origin
		case <-r.Context().Done():
		}
	})
	e := newEdge(t, storage.Route{Prefix: "/", Upstream: o.URL})
	e.Timeout = 100 * time.Millisecond

	start := time.Now()
	r := get(t, e.URL+"/slow")
	if r.status != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", r.status)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("took %s, want about 100ms", took)
	}
}
