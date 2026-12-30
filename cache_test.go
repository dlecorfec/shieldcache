package shieldcache

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

const MaxIter = 40

func fetchFib(c *Cache, n int, b *testing.B) int {
	res, err := c.Fetch("fibtest", func() (interface{}, bool, error) {
		return fib(n), true, nil
	})
	if err != nil {
		b.Fatalf("Fetch error: %s", err.Error())
	}
	r, ok := res.(int)
	if !ok {
		b.Fatalf("Fetch result is not an int")
	}
	return r
}

func fib(n int) int {
	if n < 2 {
		return n
	}
	return fib(n-1) + fib(n-2)
}

var result int

func BenchmarkCache(b *testing.B) {
	c, err := New()
	if err != nil {
		b.Fatalf("error creating cache: %s", err)
	}
	fetchFib(c, MaxIter, b)
	var r int
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		r = fetchFib(c, MaxIter, b)
	}
	result = r
}

func benchmarkAsyncPreFetch(b *testing.B) {
	c, err := New(WithTTL(1 * time.Second))
	if err != nil {
		b.Fatalf("error creating cache: %s", err)
	}
	fetchFib(c, MaxIter, b)
	time.Sleep(time.Second)
	var r int
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		r = fetchFib(c, MaxIter, b)
	}
	result = r
}

func benchmarkAsyncNoPreFetch(b *testing.B) {
	c, err := New(WithTTL(1 * time.Second))
	if err != nil {
		b.Fatalf("error creating cache: %s", err)
	}
	var r int
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		r = fetchFib(c, MaxIter, b)
	}
	result = r
}

func benchmarkNoCache(b *testing.B) {
	fib(MaxIter)
	var r int
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		r = fib(MaxIter)
	}
	result = r
}

type FetchNum int

func (nfetch FetchNum) assertNum(t *testing.T, n int) {
	if int(nfetch) != n {
		t.Fatalf("bad number of fetch %d, should be %d", int(nfetch), n)
	}
}

func TestCache(t *testing.T) {
	var nfetch FetchNum
	var mu sync.RWMutex
	c, err := New(WithSize(10), WithTTL(1*time.Second), WithNegSize(3), WithNegTTL(1*time.Second), WithNegStale(true), WithStaleFetchers(3),
		WithStaleQueueSize(1))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	fetchtest := func(key, val string) (string, error) {
		v, err := c.Fetch(key, func() (interface{}, bool, error) {
			time.Sleep(10 * time.Millisecond)
			mu.Lock()
			nfetch++
			mu.Unlock()
			if key == "err" {
				return nil, false, errors.New("test error")
			}
			return val, true, nil
		})
		if err != nil {
			return "", errors.New("fetch error: " + err.Error())
		}
		s, ok := v.(string)
		if !ok {
			return "", errors.New("value is not string")
		}
		return s, nil
	}

	// test cache locking
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			s0, err := fetchtest("key", "val")
			if err != nil {
				t.Errorf("s0: got error %v", err)
			}
			if s0 != "val" {
				t.Errorf("bad value for s0 %s", s0)
			}
			mu.RLock()
			nfetch.assertNum(t, 1)
			mu.RUnlock()
			wg.Done()
		}()
	}
	wg.Wait()
	// test stale: get stale value on first hit
	time.Sleep(1100 * time.Millisecond)
	mu.RLock()
	if int(nfetch) != 1 {
		t.Fatalf("bad number of fetch %d, should be %d", int(nfetch), 1)
	}
	mu.RUnlock()
	s3, err := fetchtest("key", "val")
	if err != nil {
		t.Fatalf("s3: got error %v", err)
	}
	if s3 != "val" {
		t.Fatalf("bad value for s3: %s", s3)
	}
	mu.RLock()
	if int(nfetch) != 1 {
		t.Fatalf("bad number of fetch %d, should be %d", int(nfetch), 1)
	}
	mu.RUnlock()

	// test stale: get refreshed value on second hit
	time.Sleep(100 * time.Millisecond)
	s4, err := fetchtest("key", "val")
	if err != nil {
		t.Fatalf("s4: got error %v", err)
	}
	if s4 != "val" {
		t.Fatalf("bad value for s4: %s", s4)
	}
	mu.RLock()
	nfetch.assertNum(t, 2)
	mu.RUnlock()

	// test negative cache (miss)
	_, err = fetchtest("err", "val")
	if err == nil {
		t.Fatalf("should get an error")
	}
	if err.Error() != "fetch error: test error" {
		t.Fatalf("error should be \"fetch error: test error\", is %v", err)
	}
	mu.RLock()
	nfetch.assertNum(t, 3)
	mu.RUnlock()

	// test negative cache (hit)
	_, err = fetchtest("err", "val")
	if err == nil {
		t.Fatalf("should get an error")
	}
	if err.Error() != "fetch error: test error" {
		t.Fatalf("error should be \"fetch error: test error\", is %v", err)
	}
	mu.RLock()
	nfetch.assertNum(t, 3)
	mu.RUnlock()
	time.Sleep(1100 * time.Millisecond)
	// test stale negative cache (hit)
	_, err = fetchtest("err", "val")
	if err == nil {
		t.Fatalf("should get an error")
	}
	if err.Error() != "fetch error: test error" {
		t.Fatalf("error should be \"fetch error: test error\", is %v", err)
	}
	mu.RLock()
	nfetch.assertNum(t, 3)
	mu.RUnlock()
	time.Sleep(100 * time.Millisecond)
	// test negative cache (hit)
	_, err = fetchtest("err", "val")
	if err == nil {
		t.Fatalf("should get an error")
	}
	if err.Error() != "fetch error: test error" {
		t.Fatalf("error should be \"fetch error: test error\", is %v", err)
	}
	mu.RLock()
	nfetch.assertNum(t, 4)
	mu.RUnlock()
}

func TestCacheWithoutNegativeStale(t *testing.T) {
	var nfetch FetchNum
	c, err := New(WithNegTTL(10 * time.Millisecond))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}

	fetchtest := func() error {
		_, err := c.Fetch("err", func() (interface{}, bool, error) {
			nfetch++
			return nil, false, errors.New("test error")
		})
		return err
	}

	if err := fetchtest(); err == nil {
		t.Fatalf("should get an error")
	}
	nfetch.assertNum(t, 1)

	if err := fetchtest(); err == nil {
		t.Fatalf("should get an error")
	}
	nfetch.assertNum(t, 1)

	time.Sleep(20 * time.Millisecond)
	if err := fetchtest(); err == nil {
		t.Fatalf("should get an error")
	}
	nfetch.assertNum(t, 2)
}

func TestCacheStats(t *testing.T) {
	c, err := New(WithTTL(10*time.Millisecond), WithNegTTL(time.Minute), WithStaleFetchers(1))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	defer c.Close()

	if _, err := c.Fetch("ok", func() (interface{}, bool, error) {
		return "value", true, nil
	}); err != nil {
		t.Fatalf("initial fetch failed: %v", err)
	}
	if _, err := c.Fetch("ok", func() (interface{}, bool, error) {
		t.Fatal("fresh cache hit should not call fetcher")
		return nil, false, nil
	}); err != nil {
		t.Fatalf("fresh hit failed: %v", err)
	}
	if _, err := c.Fetch("err", func() (interface{}, bool, error) {
		return nil, false, errors.New("test error")
	}); err == nil {
		t.Fatalf("expected fetch error")
	}
	if _, err := c.Fetch("err", func() (interface{}, bool, error) {
		t.Fatal("negative cache hit should not call fetcher")
		return nil, false, nil
	}); err == nil {
		t.Fatalf("expected cached fetch error")
	}

	refreshDone := make(chan struct{})
	time.Sleep(20 * time.Millisecond)
	if _, err := c.Fetch("ok", func() (interface{}, bool, error) {
		close(refreshDone)
		return nil, false, errors.New("refresh error")
	}); err != nil {
		t.Fatalf("stale hit failed: %v", err)
	}

	select {
	case <-refreshDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for refresh")
	}
	deadline := time.After(time.Second)
	for {
		stats := c.Stats()
		if stats.RefreshErrors == 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("timed out waiting for refresh error metric, got %d", stats.RefreshErrors)
		default:
			time.Sleep(time.Millisecond)
		}
	}

	stats := c.Stats()
	if stats.Requests != 5 {
		t.Fatalf("expected 5 requests, got %d", stats.Requests)
	}
	if stats.Hits != 3 {
		t.Fatalf("expected 3 hits, got %d", stats.Hits)
	}
	if stats.Misses != 2 {
		t.Fatalf("expected 2 misses, got %d", stats.Misses)
	}
	if stats.NewFetches != 2 {
		t.Fatalf("expected 2 new fetches, got %d", stats.NewFetches)
	}
	if stats.StaleHits != 1 {
		t.Fatalf("expected 1 stale hit, got %d", stats.StaleHits)
	}
	if stats.NegativeHits != 1 {
		t.Fatalf("expected 1 negative hit, got %d", stats.NegativeHits)
	}
	if stats.FetchErrors != 1 {
		t.Fatalf("expected 1 fetch error, got %d", stats.FetchErrors)
	}
	if stats.RefreshFetches != 1 {
		t.Fatalf("expected 1 refresh fetch, got %d", stats.RefreshFetches)
	}
	if stats.RefreshErrors != 1 {
		t.Fatalf("expected 1 refresh error, got %d", stats.RefreshErrors)
	}
	if stats.RefreshQueued != 1 {
		t.Fatalf("expected 1 queued refresh, got %d", stats.RefreshQueued)
	}
	if stats.RefreshDropped != 0 {
		t.Fatalf("expected 0 dropped refreshes, got %d", stats.RefreshDropped)
	}
	if stats.PositiveSize != 1 {
		t.Fatalf("expected positive cache size 1, got %d", stats.PositiveSize)
	}
	if stats.NegativeSize != 2 {
		t.Fatalf("expected negative cache size 2, got %d", stats.NegativeSize)
	}
}

func TestNewRejectsInvalidOptions(t *testing.T) {
	tests := []struct {
		name    string
		option  Option
		wantErr string
	}{
		{name: "negative positive size", option: WithSize(-1), wantErr: "positive cache size"},
		{name: "negative positive prune size", option: WithPruneSize(-1), wantErr: "positive cache prune size"},
		{name: "negative positive ttl", option: WithTTL(-1), wantErr: "positive cache TTL"},
		{name: "negative negative size", option: WithNegSize(-1), wantErr: "negative cache size"},
		{name: "negative negative prune size", option: WithNegPruneSize(-1), wantErr: "negative cache prune size"},
		{name: "negative negative ttl", option: WithNegTTL(-1), wantErr: "negative cache TTL"},
		{name: "zero stale fetchers", option: WithStaleFetchers(0), wantErr: "stale fetchers"},
		{name: "negative stale queue size", option: WithStaleQueueSize(-1), wantErr: "stale queue size"},
		{name: "zero fetchers", option: WithFetchers(0), wantErr: "fetchers"},
		{name: "zero shards", option: WithShards(0), wantErr: "shards"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(tt.option)
			if err == nil {
				t.Fatalf("expected error")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("expected error containing %q, got %q", tt.wantErr, err.Error())
			}
		})
	}
}

func TestCacheWithShards(t *testing.T) {
	c, err := New(WithShards(4))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	defer c.Close()

	if _, ok := c.posCache.(*shardedLRUStore); !ok {
		t.Fatalf("expected positive cache to be sharded")
	}
	if _, ok := c.negCache.(*shardedLRUStore); !ok {
		t.Fatalf("expected negative cache to be sharded")
	}
}

func TestFetchContextPassesContext(t *testing.T) {
	c, err := New()
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	defer c.Close()

	type contextKey string
	ctx := context.WithValue(context.Background(), contextKey("key"), "value")
	item, err := c.FetchContext(ctx, "key", func(ctx context.Context) (interface{}, bool, error) {
		return ctx.Value(contextKey("key")), true, nil
	})
	if err != nil {
		t.Fatalf("FetchContext failed: %v", err)
	}
	if item != "value" {
		t.Fatalf("expected context value, got %v", item)
	}
}

type observedDoneContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *observedDoneContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestFetchSharesResultWhenCacheTooSmall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := New(WithSize(0))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		var waiterValue interface{}
		var waiterErr error
		value, err := c.Fetch("key", func() (interface{}, bool, error) {
			go func() {
				waiterValue, waiterErr = c.Fetch("key", func() (interface{}, bool, error) {
					t.Error("waiter ran a duplicate fetch")
					return "duplicate", true, nil
				})
			}()
			synctest.Wait()
			return "shared", true, nil
		})
		synctest.Wait()
		if value != "shared" || err != nil || waiterValue != "shared" || waiterErr != nil {
			t.Fatalf("leader got (%v, %v), waiter got (%v, %v), want (shared, nil) for both", value, err, waiterValue, waiterErr)
		}
	})
}

func TestFetchContextSharesResultWhenCacheTooSmall(t *testing.T) {
	c, err := New(WithSize(0))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstDone := make(chan struct{})
	secondDone := make(chan struct{})
	secondWaiting := make(chan struct{})
	var secondCalls atomic.Int32
	var firstValue, secondValue interface{}
	var firstErr, secondErr error

	go func() {
		defer close(firstDone)
		firstValue, firstErr = c.FetchContext(context.Background(), "key", func(context.Context) (interface{}, bool, error) {
			close(firstStarted)
			<-releaseFirst
			return "shared", true, nil
		})
	}()
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch")
	}

	ctx := &observedDoneContext{
		Context:  context.Background(),
		observed: secondWaiting,
	}
	go func() {
		defer close(secondDone)
		secondValue, secondErr = c.FetchContext(ctx, "key", func(context.Context) (interface{}, bool, error) {
			secondCalls.Add(1)
			return "duplicate", true, nil
		})
	}()
	select {
	case <-secondWaiting:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second caller to join the fetch")
	}

	close(releaseFirst)
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch to finish")
	}
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second fetch to finish")
	}

	if firstErr != nil || secondErr != nil {
		t.Fatalf("fetch errors: first=%v, second=%v", firstErr, secondErr)
	}
	if firstValue != "shared" || secondValue != "shared" {
		t.Fatalf("got values first=%v, second=%v, want shared", firstValue, secondValue)
	}
	if calls := secondCalls.Load(); calls != 0 {
		t.Fatalf("second fetcher called %d times, want 0", calls)
	}
}

func TestFetchFetcherPanicReleasesFlightAndLimiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := New(WithSize(0), WithFetchers(1))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		var waiterValue interface{}
		var waiterErr error
		var calls int
		func() {
			defer func() {
				if got := recover(); got != "fetcher panic" {
					t.Errorf("got panic %v, want fetcher panic", got)
				}
			}()
			_, _ = c.Fetch("key", func() (interface{}, bool, error) {
				go func() {
					waiterValue, waiterErr = c.Fetch("key", func() (interface{}, bool, error) {
						calls++
						return "retry", true, nil
					})
				}()
				synctest.Wait()
				panic("fetcher panic")
			})
		}()
		synctest.Wait()
		if calls != 1 || waiterValue != "retry" || waiterErr != nil {
			t.Fatalf("waiter got (%v, %v) in %d calls, want (retry, nil) in one call", waiterValue, waiterErr, calls)
		}

		value, err := c.Fetch("other", func() (interface{}, bool, error) {
			return "reused", true, nil
		})
		if value != "reused" || err != nil {
			t.Fatalf("fetch reusing limiter got (%v, %v), want (reused, nil)", value, err)
		}
	})
}

func TestFetchContextFetcherPanicReleasesFlightAndLimiter(t *testing.T) {
	c, err := New(WithSize(0), WithFetchers(1))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstDone := make(chan struct{})
	secondDone := make(chan struct{})
	secondWaiting := make(chan struct{})
	firstPanic := make(chan interface{}, 1)
	var secondValue interface{}
	var secondErr error
	var secondCalls atomic.Int32

	go func() {
		defer close(firstDone)
		defer func() { firstPanic <- recover() }()
		_, _ = c.FetchContext(context.Background(), "key", func(context.Context) (interface{}, bool, error) {
			close(firstStarted)
			<-releaseFirst
			panic("fetcher panic")
		})
	}()
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch")
	}

	ctx := &observedDoneContext{
		Context:  context.Background(),
		observed: secondWaiting,
	}
	go func() {
		defer close(secondDone)
		secondValue, secondErr = c.FetchContext(ctx, "key", func(context.Context) (interface{}, bool, error) {
			secondCalls.Add(1)
			return "retry", true, nil
		})
	}()
	select {
	case <-secondWaiting:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second caller to join the fetch")
	}

	close(releaseFirst)
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for panicking fetch to unwind")
	}
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for retry fetch")
	}
	if got := <-firstPanic; got != "fetcher panic" {
		t.Fatalf("got panic %v, want %q", got, "fetcher panic")
	}
	if secondErr != nil {
		t.Fatalf("retry fetch failed: %v", secondErr)
	}
	if secondValue != "retry" {
		t.Fatalf("got retry value %v, want %q", secondValue, "retry")
	}
	if calls := secondCalls.Load(); calls != 1 {
		t.Fatalf("retry fetcher called %d times, want 1", calls)
	}
}

type blockingGetStore struct {
	lruStore
	key          string
	getCount     atomic.Int32
	blockAt      int32
	missObserved chan struct{}
	resume       chan struct{}
}

func newBlockingGetStore(store lruStore, key string, at int32) *blockingGetStore {
	return &blockingGetStore{
		lruStore: store, key: key, blockAt: at,
		missObserved: make(chan struct{}), resume: make(chan struct{}),
	}
}

func (s *blockingGetStore) Get(key string) *Item {
	item := s.lruStore.Get(key)
	if key == s.key && s.getCount.Add(1) == s.blockAt {
		close(s.missObserved)
		<-s.resume
	}
	return item
}

func TestZeroTTLResultSharedOnlyWithWaiters(t *testing.T) {
	tests := []struct {
		name  string
		opts  []Option
		valid bool
		err   error
	}{
		{name: "success", opts: []Option{WithTTL(0), WithStale(false)}, valid: true},
		{name: "failure", opts: []Option{WithNegTTL(0)}, err: errors.New("backend failure")},
		{name: "invalid", opts: []Option{WithNegTTL(0)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, err := New(tt.opts...)
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()

				release := make(chan struct{})
				var calls atomic.Int32
				backend := func() (interface{}, bool, error) {
					calls.Add(1)
					<-release
					return "shared", tt.valid, tt.err
				}
				check := func(value interface{}, err error) {
					if value != "shared" || err != tt.err {
						t.Errorf("got (%v, %v), want (shared, %v)", value, err, tt.err)
					}
				}
				var wg sync.WaitGroup
				for range 4 {
					wg.Go(func() { check(c.Fetch("key", backend)) })
					wg.Go(func() {
						check(c.FetchContext(context.Background(), "key", func(context.Context) (interface{}, bool, error) {
							return backend()
						}))
					})
				}
				synctest.Wait()
				close(release)
				wg.Wait()
				if got := calls.Load(); got != 1 {
					t.Fatalf("backend called %d times for one batch, want 1", got)
				}

				value, err := c.Fetch("key", func() (interface{}, bool, error) {
					return "next", true, nil
				})
				if value != "next" || err != nil {
					t.Fatalf("later request got (%v, %v), want (next, nil)", value, err)
				}
			})
		})
	}
}

func TestWaiterRetriesAfterExpiry(t *testing.T) {
	rejectStale := WithStaleValidator(func(interface{}, time.Duration) bool { return false })
	tests := []struct {
		name     string
		opts     []Option
		negative bool
		consume  bool
	}{
		{name: "stale disabled", opts: []Option{WithTTL(time.Second), WithStale(false)}},
		{name: "validator rejects", opts: []Option{WithTTL(time.Second), rejectStale}},
		{name: "negative", opts: []Option{WithNegTTL(time.Second)}, negative: true},
		{name: "consumed negative", opts: []Option{WithNegTTL(time.Second), WithNegStale(true), WithShards(4)}, negative: true, consume: true},
	}
	for _, name := range []string{"Fetch", "FetchContext"} {
		for _, tt := range tests {
			t.Run(name+"/"+tt.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c, err := New(tt.opts...)
					if err != nil {
						t.Fatal(err)
					}
					defer c.Close()
					fetch := c.Fetch
					if name == "FetchContext" {
						fetch = func(key string, f Fetcher) (interface{}, error) {
							return c.FetchContext(context.Background(), key, func(context.Context) (interface{}, bool, error) {
								return f()
							})
						}
					}

					// Pause the waiter's first lookup after the leader publishes its result.
					recheck, resume := make(chan struct{}), make(chan struct{})
					c.posCache = &blockingGetStore{
						lruStore: c.posCache, key: "key", blockAt: 4,
						missObserved: recheck, resume: resume,
					}
					var value interface{}
					var waiterErr error
					_, err = fetch("key", func() (interface{}, bool, error) {
						go func() {
							value, waiterErr = fetch("key", func() (interface{}, bool, error) {
								return "fresh", true, nil
							})
						}()
						synctest.Wait()
						return "old", !tt.negative, nil
					})
					if err != nil {
						t.Fatal(err)
					}
					<-recheck
					time.Sleep(2 * time.Second)
					if tt.consume {
						got, err := fetch("key", func() (interface{}, bool, error) {
							return "unexpected fetch", true, nil
						})
						if got != "old" || err != nil {
							t.Errorf("stale negative hit got (%v, %v), want (old, nil)", got, err)
						}
					}
					close(resume)
					synctest.Wait()
					if value != "fresh" || waiterErr != nil {
						t.Errorf("waiter got (%v, %v), want (fresh, nil)", value, waiterErr)
					}
					if stats := c.Stats(); stats.NewFetches != 2 || stats.RefreshQueued != 0 {
						t.Errorf("expected one foreground retry and no background refresh, got %+v", stats)
					}
				})
			})
		}
	}
}

func TestWaiterSharesBackendErrorWithoutNegativeCache(t *testing.T) {
	const unrelatedCancellation = "FetchContext/unrelated cancellation"
	for _, name := range []string{"Fetch", "FetchContext", unrelatedCancellation} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, err := New(WithNegSize(0))
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()

				failure := errors.New("backend failure")
				release := make(chan struct{})
				var calls atomic.Int32
				backend := func() (interface{}, bool, error) {
					calls.Add(1)
					<-release
					return "partial", false, failure
				}
				fetch := func(ctx context.Context) (interface{}, error) {
					if name == "Fetch" {
						return c.Fetch("key", backend)
					}
					return c.FetchContext(ctx, "key", func(context.Context) (interface{}, bool, error) {
						return backend()
					})
				}

				leaderCtx, cancel := context.WithCancelCause(context.Background())
				defer cancel(nil)
				var leaderValue, waiterValue interface{}
				var leaderErr, waiterErr error
				go func() { leaderValue, leaderErr = fetch(leaderCtx) }()
				synctest.Wait()
				go func() { waiterValue, waiterErr = fetch(context.Background()) }()
				synctest.Wait()
				if name == unrelatedCancellation {
					cancel(errors.New("caller stopped"))
				}
				close(release)
				synctest.Wait()

				if leaderValue != "partial" || leaderErr != failure || waiterValue != leaderValue || waiterErr != leaderErr {
					t.Errorf("leader got (%v, %v), waiter got (%v, %v), want (partial, %v) for both", leaderValue, leaderErr, waiterValue, waiterErr, failure)
				}
				if got := calls.Load(); got != 1 {
					t.Errorf("backend called %d times, want 1", got)
				}
				if stats := c.Stats(); stats.NegativeSize != 0 || stats.NegativeHits != 0 {
					t.Errorf("unexpected negative cache usage: size=%d hits=%d", stats.NegativeSize, stats.NegativeHits)
				}
			})
		})
	}
}

func TestWaiterSharesFreshErrorWithRejectedPositive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := New(WithStale(false), WithNegSize(0))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		c.posCache.Set("key", "old", -time.Second)

		failure := errors.New("backend failure")
		var value interface{}
		var waiterErr error
		_, err = c.Fetch("key", func() (interface{}, bool, error) {
			go func() {
				value, waiterErr = c.Fetch("key", func() (interface{}, bool, error) {
					return "duplicate", true, nil
				})
			}()
			synctest.Wait()
			return "failed", false, failure
		})
		synctest.Wait()
		if !errors.Is(err, failure) || !errors.Is(waiterErr, failure) || value != "failed" {
			t.Fatalf("leader error %v, waiter got (%v, %v), want the same fresh failure", err, value, waiterErr)
		}
	})
}

func TestExpiredNegativeDoesNotRemoveReplacement(t *testing.T) {
	for _, shards := range []int{1, 4} {
		t.Run(strconv.Itoa(shards), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, err := New(WithNegStale(true), WithShards(shards))
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				observed, resume := make(chan struct{}), make(chan struct{})
				c.negCache = &blockingGetStore{
					lruStore: c.negCache, key: "key", blockAt: 1,
					missObserved: observed, resume: resume,
				}
				c.negCache.Set("key", &negCacheEntry{x: "old"}, -time.Second)
				var value interface{}
				var readErr error
				go func() {
					value, readErr = c.Fetch("key", func() (interface{}, bool, error) {
						return "unexpected fetch", true, nil
					})
				}()
				<-observed
				c.negCache.Set("key", &negCacheEntry{x: "new"}, time.Minute)
				close(resume)
				synctest.Wait()
				if value != "new" || readErr != nil || c.Stats().NegativeSize != 1 {
					t.Fatalf("got (%v, %v), want the replacement negative entry to survive", value, readErr)
				}
			})
		})
	}
}

func TestOwnerRechecksAfterConcurrentRefresh(t *testing.T) {
	for _, tt := range []struct {
		name  string
		valid bool
	}{
		{name: "positive", valid: true},
		{name: "negative", valid: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, err := New(WithNegStale(true))
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()

				// Let the initial lookup miss, then pause each half of the owner's recheck.
				pos := newBlockingGetStore(c.posCache, "key", 2)
				neg := newBlockingGetStore(c.negCache, "key", 2)
				c.posCache, c.negCache = pos, neg
				var value interface{}
				var fetchErr error
				go func() {
					value, fetchErr = c.Fetch("key", func() (interface{}, bool, error) {
						return "unexpected fetch", true, nil
					})
				}()
				<-pos.missObserved
				c.negCache.Set("key", &negCacheEntry{x: "expired"}, -time.Second)
				close(pos.resume)
				<-neg.missObserved
				c.enqueueFetch("key", func() (interface{}, bool, error) {
					return "refreshed", tt.valid, nil
				}, nil)
				synctest.Wait()
				close(neg.resume)
				synctest.Wait()

				if value != "refreshed" || fetchErr != nil || c.NewFetches() != 0 {
					t.Fatalf("got (%v, %v) with %d foreground fetches, want the refresh without fetching", value, fetchErr, c.NewFetches())
				}
			})
		})
	}
}

func TestWaiterSharesFreshResultAfterExpiredNegative(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := New(WithSize(0), WithNegTTL(0))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		// Pause the waiter after the leader's fresh result has been evicted.
		recheck := newBlockingGetStore(c.posCache, "key", 4)
		c.posCache = recheck
		var value interface{}
		var waiterErr error
		_, err = c.Fetch("key", func() (interface{}, bool, error) {
			go func() {
				value, waiterErr = c.FetchContext(context.Background(), "key", func(context.Context) (interface{}, bool, error) {
					return "duplicate", true, nil
				})
			}()
			synctest.Wait()
			return "shared", true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		<-recheck.missObserved
		_, err = c.Fetch("key", func() (interface{}, bool, error) {
			return "expired", false, nil
		})
		close(recheck.resume)
		synctest.Wait()
		if err != nil || waiterErr != nil || value != "shared" {
			t.Fatalf("second fetch error %v, waiter got (%v, %v), want (shared, nil)", err, value, waiterErr)
		}
		if stats := c.Stats(); stats.NewFetches != 2 || stats.NegativeHits != 0 || stats.NegativeSize != 0 {
			t.Fatalf("expected the expired negative to be discarded without a third fetch, got %+v", stats)
		}
	})
}

func TestStaleValidatorPanicReleasesFlight(t *testing.T) {
	for _, name := range []string{"Fetch", "FetchContext"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				validating, release := make(chan struct{}), make(chan struct{})
				c, err := New(WithStaleValidator(func(interface{}, time.Duration) bool {
					close(validating)
					<-release
					panic("validator panic")
				}))
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()

				missed, resume := make(chan struct{}), make(chan struct{})
				c.posCache = &blockingGetStore{
					lruStore: c.posCache, key: "key", blockAt: 1,
					missObserved: missed, resume: resume,
				}
				recovered := make(chan interface{}, 1)
				go func() {
					defer func() { recovered <- recover() }()
					unexpected := func() (interface{}, bool, error) {
						t.Error("fetcher ran instead of validating the stale entry")
						return nil, false, nil
					}
					if name == "Fetch" {
						_, _ = c.Fetch("key", unexpected)
					} else {
						_, _ = c.FetchContext(context.Background(), "key", func(context.Context) (interface{}, bool, error) {
							return unexpected()
						})
					}
				}()
				<-missed
				c.posCache.Set("key", "stale", -time.Second)
				close(resume)
				<-validating
				c.posCache.Delete("key")

				var value interface{}
				var waiterErr error
				go func() {
					value, waiterErr = c.Fetch("key", func() (interface{}, bool, error) {
						return "retry", true, nil
					})
				}()
				synctest.Wait()
				close(release)
				if got := <-recovered; got != "validator panic" {
					t.Fatalf("got panic %v, want validator panic", got)
				}
				synctest.Wait()
				if value != "retry" || waiterErr != nil {
					t.Fatalf("waiter got (%v, %v), want (retry, nil)", value, waiterErr)
				}
			})
		})
	}
}

func TestFetchRecheckDoesNotShareStaleNegative(t *testing.T) {
	for _, name := range []string{"Fetch", "FetchContext"} {
		t.Run(name, func(t *testing.T) {
			c, err := New(WithNegStale(true))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()

			recheck, resume := make(chan struct{}), make(chan struct{})
			c.posCache = &blockingGetStore{
				lruStore: c.posCache, key: "key", blockAt: 2,
				missObserved: recheck, resume: resume,
			}
			ownerDone := make(chan struct{})
			go func() {
				defer close(ownerDone)
				f := func() (interface{}, bool, error) {
					return "unexpected fetch", true, nil
				}
				var value interface{}
				var err error
				if name == "Fetch" {
					value, err = c.Fetch("key", f)
				} else {
					value, err = c.FetchContext(context.Background(), "key", func(context.Context) (interface{}, bool, error) {
						return f()
					})
				}
				if value != "stale" || err != nil {
					t.Errorf("owner got (%v, %v), want (stale, nil)", value, err)
				}
			}()
			select {
			case <-recheck:
			case <-time.After(time.Second):
				close(resume)
				t.Fatal("owner did not recheck the cache")
			}

			ctx := &observedDoneContext{Context: context.Background(), observed: make(chan struct{})}
			waiterDone := make(chan struct{})
			go func() {
				defer close(waiterDone)
				value, err := c.FetchContext(ctx, "key", func(context.Context) (interface{}, bool, error) {
					return "fresh", true, nil
				})
				if value != "fresh" || err != nil {
					t.Errorf("waiter got (%v, %v), want (fresh, nil)", value, err)
				}
			}()
			select {
			case <-ctx.observed:
			case <-time.After(time.Second):
				close(resume)
				t.Fatal("waiter did not join the fetch")
			}
			c.negCache.Set("key", &negCacheEntry{x: "stale"}, -time.Second)
			close(resume)
			<-ownerDone
			<-waiterDone
		})
	}
}

func TestFetchRechecksCacheAfterInitialMiss(t *testing.T) {
	testFetchRechecksCacheAfterInitialMiss(t, func(c *Cache, key string, f Fetcher) (interface{}, error) {
		return c.Fetch(key, f)
	})
}

func TestFetchContextRechecksCacheAfterInitialMiss(t *testing.T) {
	testFetchRechecksCacheAfterInitialMiss(t, func(c *Cache, key string, f Fetcher) (interface{}, error) {
		return c.FetchContext(context.Background(), key, func(context.Context) (interface{}, bool, error) {
			return f()
		})
	})
}

func testFetchRechecksCacheAfterInitialMiss(t *testing.T, fetch func(*Cache, string, Fetcher) (interface{}, error)) {
	t.Helper()
	c, err := New()
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	defer c.Close()

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstDone := make(chan struct{})
	secondMissObserved := make(chan struct{})
	resumeSecond := make(chan struct{})
	secondDone := make(chan struct{})
	var releaseFirstOnce sync.Once
	var resumeSecondOnce sync.Once
	defer releaseFirstOnce.Do(func() { close(releaseFirst) })
	defer resumeSecondOnce.Do(func() { close(resumeSecond) })

	c.posCache = &blockingGetStore{
		lruStore:     c.posCache,
		key:          "key",
		blockAt:      3,
		missObserved: secondMissObserved,
		resume:       resumeSecond,
	}

	go func() {
		defer close(firstDone)
		_, _ = fetch(c, "key", func() (interface{}, bool, error) {
			close(firstStarted)
			<-releaseFirst
			return "value", true, nil
		})
	}()
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch to start")
	}

	var secondValue interface{}
	var secondErr error
	var secondFetchCalls atomic.Int32
	go func() {
		defer close(secondDone)
		secondValue, secondErr = fetch(c, "key", func() (interface{}, bool, error) {
			secondFetchCalls.Add(1)
			return "duplicate", true, nil
		})
	}()
	select {
	case <-secondMissObserved:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second cache miss")
	}

	releaseFirstOnce.Do(func() { close(releaseFirst) })
	select {
	case <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch to finish")
	}
	resumeSecondOnce.Do(func() { close(resumeSecond) })
	select {
	case <-secondDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second fetch to finish")
	}

	if secondErr != nil {
		t.Fatalf("second fetch failed: %v", secondErr)
	}
	if secondValue != "value" {
		t.Fatalf("got %v, want cached value", secondValue)
	}
	if calls := secondFetchCalls.Load(); calls != 0 {
		t.Fatalf("second fetcher called %d times, want 0", calls)
	}
}

func TestFetchContextCanceledBeforeStart(t *testing.T) {
	c, err := New()
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = c.FetchContext(ctx, "key", func(context.Context) (interface{}, bool, error) {
		t.Fatal("fetcher should not be called with canceled context")
		return nil, false, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestFetchContextCancelsWaitingForSameKey(t *testing.T) {
	c, err := New()
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	defer c.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_, _ = c.Fetch("key", func() (interface{}, bool, error) {
			close(started)
			<-release
			return "value", true, nil
		})
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	_, err = c.FetchContext(ctx, "key", func(context.Context) (interface{}, bool, error) {
		t.Fatal("second fetcher should not be called while first fetch is in progress")
		return nil, false, nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}

	close(release)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch to finish")
	}
}

func TestFetchContextCancelsWaitingForFetchLimiter(t *testing.T) {
	c, err := New(WithFetchers(1))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	defer c.Close()

	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_, _ = c.Fetch("first", func() (interface{}, bool, error) {
			close(started)
			<-release
			return "value", true, nil
		})
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	_, err = c.FetchContext(ctx, "second", func(context.Context) (interface{}, bool, error) {
		t.Fatal("second fetcher should not be called without a fetch limiter slot")
		return nil, false, nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}

	close(release)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first fetch to finish")
	}

	item, err := c.Fetch("second", func() (interface{}, bool, error) {
		return "second", true, nil
	})
	if err != nil {
		t.Fatalf("retry fetch failed: %v", err)
	}
	if item != "second" {
		t.Fatalf("expected retry value, got %v", item)
	}
}

func TestWaiterRetriesAfterLeaderCancellation(t *testing.T) {
	cause := errors.New("leader stopped")
	priorErr := errors.New("earlier backend failure")
	noNegativeCache := []Option{WithNegSize(0)}
	onePositive := []Option{WithStale(false), WithSize(1)}
	tests := []struct {
		name     string
		deadline bool
		fetchErr func(context.Context) error
		opts     []Option
		priorErr error
		evict    bool
		replace  bool
	}{
		{name: "context error", fetchErr: context.Context.Err},
		{
			name:     "prior error with rejected stale positive",
			fetchErr: context.Context.Err,
			opts:     onePositive,
			priorErr: priorErr,
		},
		{
			name:     "prior error after positive eviction",
			fetchErr: context.Context.Err,
			opts:     onePositive,
			priorErr: priorErr,
			evict:    true,
		},
		{
			name:     "replacement error after positive eviction",
			fetchErr: context.Cause,
			opts:     onePositive,
			priorErr: priorErr,
			evict:    true,
			replace:  true,
		},
		{name: "cancel cause", fetchErr: context.Cause},
		{name: "cancel cause uncached", fetchErr: context.Cause, opts: noNegativeCache},
		{name: "deadline cause", deadline: true, fetchErr: context.Cause},
		{name: "deadline cause uncached", deadline: true, fetchErr: context.Cause, opts: noNegativeCache},
		{name: "wrapped cause", fetchErr: func(ctx context.Context) error {
			return fmt.Errorf("fetch failed: %w", context.Cause(ctx))
		}},
	}
	for _, name := range []string{"Fetch", "FetchContext"} {
		for _, tt := range tests {
			t.Run(name+"/"+tt.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c, err := New(tt.opts...)
					if err != nil {
						t.Fatal(err)
					}
					defer c.Close()

					if tt.priorErr != nil {
						c.posCache.Set("key", "stale", -time.Second)
						c.negCache.Set("key", &negCacheEntry{x: "old result", err: tt.priorErr}, time.Minute)
					}

					ctx, cancel := context.WithCancelCause(context.Background())
					defer cancel(nil)
					if tt.deadline {
						var stop context.CancelFunc
						ctx, stop = context.WithDeadlineCause(ctx, time.Now().Add(time.Second), cause)
						defer stop()
					}
					var waiterValue interface{}
					var waiterErr, fetchErr error
					var calls int
					retry := func() (interface{}, bool, error) {
						calls++
						return "retry", true, nil
					}
					leaderValue, err := c.FetchContext(ctx, "key", func(ctx context.Context) (interface{}, bool, error) {
						go func() {
							if name == "Fetch" {
								waiterValue, waiterErr = c.Fetch("key", retry)
							} else {
								waiterValue, waiterErr = c.FetchContext(context.Background(), "key", func(context.Context) (interface{}, bool, error) {
									return retry()
								})
							}
						}()
						synctest.Wait()
						if calls != 0 {
							t.Error("waiter fetched before the leader was canceled")
						}
						if tt.evict {
							c.posCache.Set("other", "other", time.Minute)
						}
						if tt.replace {
							// A refresh can report the same error in a new entry.
							c.negCache.Set("key", &negCacheEntry{x: "new result", err: tt.priorErr}, time.Minute)
						}
						if !tt.deadline {
							cancel(cause)
						}
						<-ctx.Done()
						fetchErr = tt.fetchErr(ctx)
						return "partial", false, fetchErr
					})
					synctest.Wait()
					if leaderValue != "partial" || err != fetchErr || fetchErr == nil {
						t.Fatalf("leader got (%v, %v), want (partial, %v)", leaderValue, err, fetchErr)
					}
					if tt.replace {
						if calls != 0 || waiterValue != "new result" || waiterErr != tt.priorErr {
							t.Fatalf("waiter got (%v, %v) in %d calls, want the replacement without retrying", waiterValue, waiterErr, calls)
						}
						return
					}
					if calls != 1 || waiterValue != "retry" || waiterErr != nil {
						t.Fatalf("waiter got (%v, %v) in %d calls, want (retry, nil) in one call", waiterValue, waiterErr, calls)
					}
				})
			})
		}
	}
}

func TestWaiterSkipsPriorErrorAcrossCacheOnlyFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := New(WithStale(false), WithSize(1))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		priorErr := errors.New("earlier backend failure")
		c.posCache.Set("key", "stale", -time.Second)
		c.negCache.Set("key", &negCacheEntry{err: priorErr}, time.Minute)

		// After the leader's two lookups and the waiter's first, pause an
		// independent caller that saw the stale positive before eviction.
		otherMiss := newBlockingGetStore(c.posCache, "key", 4)
		c.posCache = otherMiss
		// The inner store pauses the waiter, so the other caller reaches
		// the outer store first, while it owns the next flight.
		waiterCheck := newBlockingGetStore(c.negCache, "key", 1)
		otherCheck := newBlockingGetStore(waiterCheck, "key", 1)
		c.negCache = otherCheck

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var value interface{}
		var waiterErr, otherErr error
		_, err = c.FetchContext(ctx, "key", func(ctx context.Context) (interface{}, bool, error) {
			go func() {
				value, waiterErr = c.Fetch("key", func() (interface{}, bool, error) {
					return "retry", true, nil
				})
			}()
			synctest.Wait()
			go func() {
				_, otherErr = c.Fetch("key", func() (interface{}, bool, error) {
					return "unexpected fetch", true, nil
				})
			}()
			<-otherMiss.missObserved
			c.posCache.Set("other", "other", time.Minute)
			cancel()
			return nil, false, ctx.Err()
		})
		<-waiterCheck.missObserved
		close(otherMiss.resume)
		<-otherCheck.missObserved
		close(waiterCheck.resume)
		synctest.Wait()
		close(otherCheck.resume)
		synctest.Wait()

		if err != context.Canceled || otherErr != priorErr || waiterErr != nil || value != "retry" {
			t.Fatalf("leader error %v, independent error %v, waiter got (%v, %v)", err, otherErr, value, waiterErr)
		}
	})
}

func TestFetchContextCancellationIsNotNegativeCached(t *testing.T) {
	c, err := New(WithNegTTL(time.Minute))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithCancel(context.Background())
	_, err = c.FetchContext(ctx, "key", func(ctx context.Context) (interface{}, bool, error) {
		cancel()
		return nil, false, ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	var calls int
	item, err := c.Fetch("key", func() (interface{}, bool, error) {
		calls++
		return "value", true, nil
	})
	if err != nil {
		t.Fatalf("retry fetch failed: %v", err)
	}
	if item != "value" {
		t.Fatalf("expected retry value, got %v", item)
	}
	if calls != 1 {
		t.Fatalf("expected retry fetcher to be called once, got %d", calls)
	}
}

func TestCacheClose(t *testing.T) {
	c, err := New()
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}

	c.Close()
	c.Close()

	_, err = c.Fetch("key", func() (interface{}, bool, error) {
		t.Fatal("fetcher should not be called after Close")
		return nil, false, nil
	})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
}

func TestCacheCloseWaitsForStaleFetch(t *testing.T) {
	c, err := New(WithTTL(0), WithStaleFetchers(1))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var calls int32
	fetcher := func() (interface{}, bool, error) {
		if atomic.AddInt32(&calls, 1) == 2 {
			close(started)
			<-release
		}
		return "value", true, nil
	}

	if _, err := c.Fetch("key", fetcher); err != nil {
		t.Fatalf("initial fetch failed: %v", err)
	}
	if _, err := c.Fetch("key", fetcher); err != nil {
		t.Fatalf("stale fetch failed: %v", err)
	}

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for stale fetch to start")
	}

	closeStarted := make(chan struct{})
	closed := make(chan struct{})
	go func() {
		close(closeStarted)
		c.Close()
		close(closed)
	}()
	<-closeStarted

	select {
	case <-closed:
		t.Fatal("Close returned before stale fetch completed")
	default:
	}

	close(release)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Close")
	}
}

func TestCacheCloseContextTimesOut(t *testing.T) {
	c, err := New(WithTTL(0), WithStaleFetchers(1))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var calls int32
	fetcher := func() (interface{}, bool, error) {
		if atomic.AddInt32(&calls, 1) == 2 {
			close(started)
			<-release
		}
		return "value", true, nil
	}

	if _, err := c.Fetch("key", fetcher); err != nil {
		t.Fatalf("initial fetch failed: %v", err)
	}
	if _, err := c.Fetch("key", fetcher); err != nil {
		t.Fatalf("stale fetch failed: %v", err)
	}

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for stale fetch to start")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	if err := c.CloseContext(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context deadline exceeded, got %v", err)
	}

	_, err = c.Fetch("key", func() (interface{}, bool, error) {
		t.Fatal("fetcher should not be called after CloseContext")
		return nil, false, nil
	})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}

	close(release)
	waitCtx, waitCancel := context.WithTimeout(context.Background(), time.Second)
	defer waitCancel()
	if err := c.CloseContext(waitCtx); err != nil {
		t.Fatalf("expected CloseContext to finish after release, got %v", err)
	}
}

func TestCacheQueueDrop(t *testing.T) {
	var nfetch FetchNum
	var mu sync.Mutex
	c, err := New(WithSize(10), WithTTL(1*time.Second), WithNegSize(3),
		WithPruneSize(1), WithNegPruneSize(1), WithNegTTL(1*time.Second), WithStaleFetchers(3),
		WithStaleQueueSize(1))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	fetchtest := func(key, val string) (string, error) {
		v, err := c.Fetch(key, func() (interface{}, bool, error) {
			time.Sleep(10 * time.Millisecond)
			mu.Lock()
			nfetch++
			mu.Unlock()
			if key == "err" {
				return nil, false, errors.New("test error")
			}
			return val, true, nil
		})
		if err != nil {
			return "", errors.New("fetch error: " + err.Error())
		}
		s, ok := v.(string)
		if !ok {
			return "", errors.New("value is not string")
		}
		return s, nil
	}

	fetchtest("a", "val")
	fetchtest("b", "val")
	fetchtest("c", "val")
	fetchtest("d", "val")
	fetchtest("e", "val")
	mu.Lock()
	nfetch.assertNum(t, 5)
	mu.Unlock()
	time.Sleep(1100 * time.Millisecond)
	fetchtest("a", "val")
	fetchtest("b", "val")
	fetchtest("c", "val")
	fetchtest("d", "val")
	fetchtest("e", "val")
	time.Sleep(200 * time.Millisecond)
	// a, b, c have been refreshed by the 3 stale workers
	// d's refresh has been queued and done
	// e's refresh has been dropped because of full queue
	mu.Lock()
	nfetch.assertNum(t, 9)
	mu.Unlock()
	stats := c.Stats()
	if stats.RefreshQueued != 4 {
		t.Fatalf("expected 4 queued refreshes, got %d", stats.RefreshQueued)
	}
	if stats.RefreshDropped != 1 {
		t.Fatalf("expected 1 dropped refresh, got %d", stats.RefreshDropped)
	}
}

func TestBackendFail(t *testing.T) {
	var nfetch FetchNum
	var mu sync.RWMutex
	c, err := New(WithSize(10), WithTTL(1*time.Second), WithNegSize(3), WithNegTTL(1*time.Second), WithStaleFetchers(3),
		WithStaleQueueSize(1))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	fetchtest := func(key, val string) (string, error) {
		v, err := c.Fetch(key, func() (interface{}, bool, error) {
			time.Sleep(10 * time.Millisecond)
			mu.Lock()
			nfetch++
			mu.Unlock()
			if val == "" {
				return "", false, errors.New("test")
			}
			if val == "flush" {
				return "", false, nil
			}
			return val, true, nil
		})
		if err != nil {
			return "", errors.New("fetch error: " + err.Error())
		}
		s, ok := v.(string)
		if !ok {
			return "", errors.New("value is not string")
		}
		return s, nil
	}

	var s string
	s, err = fetchtest("foo", "bar")
	if s != "bar" {
		t.Errorf("got \"%s\", expected \"bar\"", s)
	}
	time.Sleep(1100 * time.Millisecond)
	// test stale
	s, err = fetchtest("foo", "baz")
	if s != "bar" {
		t.Errorf("got \"%s\", expected \"bar\"", s)
	}
	time.Sleep(1100 * time.Millisecond)
	s, err = fetchtest("foo", "")
	if s != "baz" {
		t.Errorf("got \"%s\", expected \"baz\"", s)
	}
	time.Sleep(1100 * time.Millisecond)
	s, err = fetchtest("foo", "flush")
	if s != "baz" {
		t.Errorf("got \"%s\", expected \"baz\"", s)
	}
	time.Sleep(100 * time.Millisecond)
	s, err = fetchtest("foo", "flush")
	if s != "" {
		t.Errorf("got \"%s\", expected \"\"", s)
	}
}

func TestCacheConcurrency(t *testing.T) {
	targetConcurr := 10
	c, err := New(WithFetchers(targetConcurr))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	var concurrencyCount int32
	var maxConcurr int32
	fetchtest := func(key, val string) (string, error) {
		v, err := c.Fetch(key, func() (interface{}, bool, error) {
			atomic.AddInt32(&concurrencyCount, 1)
			x := atomic.LoadInt32(&concurrencyCount)
			max := atomic.LoadInt32(&maxConcurr)
			if x > max {
				atomic.StoreInt32(&maxConcurr, x)
			}
			defer atomic.AddInt32(&concurrencyCount, -1)
			time.Sleep(10 * time.Millisecond)
			x = atomic.LoadInt32(&concurrencyCount)
			max = atomic.LoadInt32(&maxConcurr)
			if x > max {
				atomic.StoreInt32(&maxConcurr, x)
			}
			if key == "err" {
				return nil, false, errors.New("test error")
			}
			return val, true, nil
		})
		if err != nil {
			return "", errors.New("fetch error: " + err.Error())
		}
		s, ok := v.(string)
		if !ok {
			return "", errors.New("value is not string")
		}
		return s, nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			s0, err := fetchtest(strconv.Itoa(rand.Intn(100000)), "val")
			if err != nil {
				t.Errorf("s0: got error %v", err)
			}
			if s0 != "val" {
				t.Errorf("bad value for s0 %s", s0)
			}
			wg.Done()
		}()
	}
	wg.Wait()
	if maxConcurr != int32(targetConcurr) {
		t.Errorf("got max concurrency %d, expected %d", maxConcurr, targetConcurr)
	}
}

func TestCacheTooSmall(t *testing.T) {
	targetConcurr := 10
	c, err := New(WithSize(0), WithFetchers(targetConcurr))
	if err != nil {
		t.Fatalf("failed creating cache: %v", err)
	}
	var concurrencyCount int32
	var maxConcurr int32
	fetchtest := func(key, val string) (string, error) {
		v, err := c.Fetch(key, func() (interface{}, bool, error) {
			atomic.AddInt32(&concurrencyCount, 1)
			x := atomic.LoadInt32(&concurrencyCount)
			max := atomic.LoadInt32(&maxConcurr)
			if x > max {
				atomic.StoreInt32(&maxConcurr, x)
			}
			defer atomic.AddInt32(&concurrencyCount, -1)
			time.Sleep(10 * time.Millisecond)
			x = atomic.LoadInt32(&concurrencyCount)
			max = atomic.LoadInt32(&maxConcurr)
			if x > max {
				atomic.StoreInt32(&maxConcurr, x)
			}
			if key == "err" {
				return nil, false, errors.New("test error")
			}
			return val, true, nil
		})
		if err != nil {
			return "", errors.New("fetch error: " + err.Error())
		}
		s, ok := v.(string)
		if !ok {
			return "", errors.New("value is not string")
		}
		return s, nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			s0, err := fetchtest(strconv.Itoa(rand.Intn(100000)), "val")
			if err != nil {
				t.Errorf("s0: got error %v", err)
			}
			if s0 != "val" {
				t.Errorf("bad value for s0 %s", s0)
			}
			wg.Done()
		}()
	}
	wg.Wait()
	if maxConcurr != int32(targetConcurr) {
		t.Errorf("got max concurrency %d, expected %d", maxConcurr, targetConcurr)
	}
}
