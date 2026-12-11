package main

import (
	"context"
	"encoding/json"
	"time"


	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"github.com/kmpat339/surge-proof-clinic-booking/src/slotstore"

)
// counts slot-list lookups by result and grafana panel reads it
var cacheRequests = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "cache_requests_total",
	Help: "slot-list cache lookups by result (hit or miss)",
}, []string{"result"})

// slot store with redis cache in front of ListOpen
type cachedStore struct {
	slotstore.Store
	rdb *redis.Client
	ttl time.Duration
}

// wraps the store in the cache when CACHE_TTL_MS > 0  and REDIS_ADDR is set
func withCache(store slotstore.Store, redisAddr string, ttl time.Duration) (slotstore.Store, string) {
	// no cache
	if ttl == 0 || redisAddr == "" {
		return store, "off"
	}

	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
		ReadTimeout: 200 * time.Millisecond, 
		WriteTimeout: 200 * time.Millisecond,
	})
	return &cachedStore{Store: store, rdb: rdb, ttl: ttl}, "on, ttl=" + ttl.String()
}

// checks redis first. on a miss it reads the store and caches the list for ttll
func (c *cachedStore) ListOpen(ctx context.Context, clinicID, apptType string) ([]slotstore.Slot, error) {
	key := "slots:" + clinicID + ":" + apptType

	// first try the cache. ask redis for value stored at key
	if data, err := c.rdb.Get(ctx, key).Bytes(); err == nil {
		// make empty list to fill
		var slots []slotstore.Slot
		// turn bytes into slots
		if json.Unmarshal(data, &slots) == nil {
			// count the hit and return
			cacheRequests.WithLabelValues("hit").Inc()
			return slots, nil
		}
	}

		// it was a miss so read the store then save list for next requests
		// count the hits
		cacheRequests.WithLabelValues("miss").Inc()
		slots, err := c.Store.ListOpen(ctx, clinicID, apptType)
		if err != nil {
			return nil, err
		}
		if data, err := json.Marshal(slots); err == nil {
			// even if saving fails the patient gets the list
			c.rdb.Set(ctx, key, data, c.ttl)
		}
		return slots, nil
	}
