// Package memory implements the storage interfaces with plain Go maps.
//
// Cache is the edge's L1: the fastest place to find a response, but it
// lives inside one process, so every edge has its own copy and loses it
// on restart. RouteRepository exists so tests can run without Postgres.
package memory

import (
	"container/list" // For doubly linked list to implement LRU eviction
	"context"
	"sort"
	"sync"
	"time"

	"golang-proxy/internal/storage"
)

// Cache is an in-process storage.Cache. The zero value is not usable;
// call NewCache.
type Cache struct {
	// MaxEntries caps how many entries the cache holds; 0 means no cap.
	//
	// TODO(ex-6): it is not enforced yet, so a client that requests
	// /?a=1, /?a=2, ... grows this map until the process runs out of
	// memory. Evict the least recently used entry when Set goes over the cap.
	MaxEntries int

	mu    sync.Mutex
	items map[string]*list.Element
	now   func() time.Time // replaced in tests to move time forward
	order *list.List       // Doubly linked list to track LRU order
}

type cacheItem struct {
	key   string
	entry storage.Entry
}

// NewCache returns an empty cache.
func NewCache() *Cache {
	return &Cache{items: make(map[string]*list.Element), now: time.Now, order: list.New()}
}

// Get implements storage.Cache.
func (c *Cache) Get(_ context.Context, key string) (storage.Entry, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Get the linked list element for the key. If it doesn't exist, return a miss.
	element, ok := c.items[key]
	if !ok {
		return storage.Entry{}, false, nil
	}

	// Get the cache item from the linked list element.
	item := element.Value.(*cacheItem)

	// Check if the entry has expired. If it has, remove it from the cache and return a miss.
	if !c.now().Before(item.entry.Expires) {
		delete(c.items, key) // expired: drop it on the way out
		c.order.Remove(element)
		return storage.Entry{}, false, nil
	}

	// Move the accessed item to the front of the order list to mark it as recently used.
	c.order.MoveToFront(element)
	return item.entry, true, nil
}

// Set implements storage.Cache.
func (c *Cache) Set(_ context.Context, key string, e storage.Entry) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// If the key already exists, update the entry and move it to the front of the order list.
	if element, ok := c.items[key]; ok {
		element.Value.(*cacheItem).entry = e
		c.order.MoveToFront(element)
		return nil
	}

	// If the key doesn't exist, create a new cache item and add it to the front of the order list.
	item := &cacheItem{key: key, entry: e}
	element := c.order.PushFront(item)
	c.items[key] = element

	// If MaxEntries is set and the number of items exceeds it, evict the least recently used item.
	if c.MaxEntries > 0 && len(c.items) > c.MaxEntries {
		oldest := c.order.Back()
		if oldest != nil {
			oldestItem := oldest.Value.(*cacheItem)
			delete(c.items, oldestItem.key)
			c.order.Remove(oldest)
		}
	}
	return nil
}

// Purge implements storage.Cache.
func (c *Cache) Purge(_ context.Context, prefix string) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	n := 0

	// Delete every key whose path is under the given prefix.
	// Use the KeyUnder function to determine if a key should be purged.
	for key := range c.items {
		if storage.KeyUnder(key, prefix) {
			c.order.Remove(c.items[key])
			delete(c.items, key)
			n++
		}
	}
	return n, nil
}

// List implements storage.Cache.
func (c *Cache) List(_ context.Context) ([]storage.Item, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	items := make([]storage.Item, 0, len(c.items))

	// Iterate over the items in the cache and create a list of storage.Item for each live entry.
	for key, element := range c.items {
		item := element.Value.(*cacheItem)
		e := item.entry

		if !now.Before(e.Expires) {
			continue
		}

		items = append(items, storage.Item{
			Key:     key,
			Status:  e.Status,
			Bytes:   len(e.Body),
			TTLLeft: int(e.Expires.Sub(now).Seconds()),
		})
	}

	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	return items, nil
}

// Len returns how many entries are stored, expired ones included.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}
