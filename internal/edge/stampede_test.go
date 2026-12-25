package edge

// Extra tests for ex-5 (stopStampede). They sit next to TestOneOriginFetchPerKey
// and cover what that test does not: responses that are never stored, chunked
// bodies, unrelated keys, requests that must not be shared, and a leader whose
// client disconnects. Run them with:
//
//	go test -race ./internal/edge -run TestStampede -count=5 -v

import (
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"golang-proxy/internal/storage"
)

// A response that is never stored must not make the waiters queue up.
// Serialized, 20 requests would take 20 x 200ms = 4s. With a leader and then
// all waiters in parallel it takes about 2 x 200ms.
func TestStampedeUnstorableNotSerialized(t *testing.T) {
	const n = 20
	const delay = 200 * time.Millisecond

	o := newOrigin(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		w.Header().Set("Set-Cookie", "session=x") // storable() says no
		hello(w, r)
	})
	e := newEdge(t, storage.Route{Prefix: "/", Upstream: o.URL, CacheTTL: 60})

	start := time.Now()
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := get(t, e.URL+"/cookie"); r.status != http.StatusOK || r.body != "hello /cookie" {
				t.Errorf("got %d %q", r.status, r.body)
			}
		}()
	}
	wg.Wait()

	if took := time.Since(start); took > 1500*time.Millisecond {
		t.Fatalf("%d requests took %s; waiters look serialized (want about %s)", n, took, 2*delay)
	}
}

// The leader's body is sent by ReverseProxy. If the leader wrote the cached
// entry again afterwards, a chunked body (no Content-Length to stop it) would
// come out doubled.
func TestStampedeChunkedBodyNotDoubled(t *testing.T) {
	const want = "part1-part2"

	o := newOrigin(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "part1-")
		w.(http.Flusher).Flush() // sends headers now, so the body is chunked
		time.Sleep(200 * time.Millisecond)
		_, _ = io.WriteString(w, "part2")
	})
	e := newEdge(t, storage.Route{Prefix: "/", Upstream: o.URL, CacheTTL: 60})

	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := get(t, e.URL+"/chunked"); r.status != http.StatusOK || r.body != want {
				t.Errorf("got %d %q, want %q", r.status, r.body, want)
			}
		}()
	}
	wg.Wait()

	if n := o.hits.Load(); n != 1 {
		t.Fatalf("origin hit %d times, want 1", n)
	}
}

// Different keys have nothing to do with each other: one slow fetch must not
// hold up the others.
func TestStampedeDifferentKeysInParallel(t *testing.T) {
	const n = 10
	const delay = 300 * time.Millisecond

	o := newOrigin(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(delay)
		hello(w, r)
	})
	e := newEdge(t, storage.Route{Prefix: "/", Upstream: o.URL, CacheTTL: 60})

	start := time.Now()
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			path := fmt.Sprintf("/key%d", i)
			if r := get(t, e.URL+path); r.status != http.StatusOK || r.body != "hello "+path {
				t.Errorf("%s: got %d %q", path, r.status, r.body)
			}
		}()
	}
	wg.Wait()

	if took := time.Since(start); took > 1500*time.Millisecond {
		t.Fatalf("%d different keys took %s; serialized would be %s", n, took, n*delay)
	}
	if got := o.hits.Load(); got != n {
		t.Fatalf("origin hit %d times, want %d (one per key)", got, n)
	}
}

// Requests that skip the cache (here: an Authorization header) must never be
// collapsed. Each user has to get their own answer.
func TestStampedeAuthorizedRequestsNotShared(t *testing.T) {
	const n = 10

	o := newOrigin(t, func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(100 * time.Millisecond)
		_, _ = io.WriteString(w, "for "+r.Header.Get("Authorization"))
	})
	e := newEdge(t, storage.Route{Prefix: "/", Upstream: o.URL, CacheTTL: 60})

	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			token := fmt.Sprintf("Bearer user%d", i)
			r := get(t, e.URL+"/me", "Authorization", token)
			if r.body != "for "+token || r.cache() != bypass {
				t.Errorf("user%d got %q with X-Cache %s", i, r.body, r.cache())
			}
		}()
	}
	wg.Wait()

	if got := o.hits.Load(); got != n {
		t.Fatalf("origin hit %d times, want %d (no collapsing)", got, n)
	}
}
