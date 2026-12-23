package memory

import (
	"context"
	"fmt"
	"testing"
	"time"

	"golang-proxy/internal/storage"
)

func TestCacheExpires(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	c := NewCache()
	c.now = func() time.Time { return now }

	_ = c.Set(ctx, "/a", storage.Entry{Status: 200, Expires: now.Add(time.Second)})
	if _, ok, _ := c.Get(ctx, "/a"); !ok {
		t.Fatal("fresh entry must be a hit")
	}

	now = now.Add(time.Second)
	if _, ok, _ := c.Get(ctx, "/a"); ok {
		t.Fatal("entry must expire at Expires")
	}
	if c.Len() != 0 {
		t.Fatal("expired entry must be removed on Get")
	}
}

func TestCachePurge(t *testing.T) {
	ctx := context.Background()
	c := NewCache()
	later := time.Now().Add(time.Minute)
	for _, key := range []string{"/img/a.png", "/img/b.png?w=1", "/imgs/c.png", "/"} {
		_ = c.Set(ctx, key, storage.Entry{Expires: later})
	}

	n, _ := c.Purge(ctx, "/img")
	if n != 2 {
		t.Fatalf("purged %d, want 2", n)
	}
	items, _ := c.List(ctx)
	if len(items) != 2 || items[0].Key != "/" || items[1].Key != "/imgs/c.png" {
		t.Fatalf("left %+v", items)
	}
}

// Exercise 6. Delete the t.Skip line once MaxEntries is enforced.
func TestCacheEvictsLeastRecentlyUsed(t *testing.T) {
	ctx := context.Background()
	c := NewCache()
	c.MaxEntries = 2
	later := time.Now().Add(time.Minute)

	_ = c.Set(ctx, "/a", storage.Entry{Expires: later})
	_ = c.Set(ctx, "/b", storage.Entry{Expires: later})
	_, _, _ = c.Get(ctx, "/a") // /a is now used more recently than /b
	_ = c.Set(ctx, "/c", storage.Entry{Expires: later})

	if c.Len() != 2 {
		t.Fatalf("Len = %d, want 2", c.Len())
	}
	for key, want := range map[string]bool{"/a": true, "/b": false, "/c": true} {
		if _, ok, _ := c.Get(ctx, key); ok != want {
			t.Errorf("%s present = %v, want %v", key, ok, want)
		}
	}

	for i := range 1000 {
		_ = c.Set(ctx, fmt.Sprintf("/?n=%d", i), storage.Entry{Expires: later})
	}
	if c.Len() > 2 {
		t.Fatalf("Len = %d after 1000 sets, want <= 2", c.Len())
	}
}
