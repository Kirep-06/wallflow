package middleware

import (
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"wallpaper-feed/internal/pkg/errno"
	"wallpaper-feed/internal/pkg/response"
)

const (
	defaultRateLimitMaxEntries      = 10000
	defaultRateLimitStaleTTL        = 10 * time.Minute
	defaultRateLimitCleanupInterval = 5 * time.Minute
)

type ipBucket struct {
	tokens   float64
	lastSeen time.Time
}

type ipRateLimiter struct {
	mu              sync.Mutex
	rate            float64
	burst           float64
	maxEntries      int
	staleTTL        time.Duration
	cleanupInterval time.Duration
	lastCleanup     time.Time
	now             func() time.Time
	buckets         map[string]*ipBucket
}

func newIPRateLimiter(ratePerSec float64, burst int, now func() time.Time) *ipRateLimiter {
	if ratePerSec <= 0 {
		ratePerSec = 1
	}
	if burst < 1 {
		burst = 1
	}
	if now == nil {
		now = time.Now
	}
	return &ipRateLimiter{
		rate:            ratePerSec,
		burst:           float64(burst),
		maxEntries:      defaultRateLimitMaxEntries,
		staleTTL:        defaultRateLimitStaleTTL,
		cleanupInterval: defaultRateLimitCleanupInterval,
		lastCleanup:     now(),
		now:             now,
		buckets:         make(map[string]*ipBucket),
	}
}

// allow 检查指定 key 是否有可用令牌；若被限流，返回建议重试等待秒数（至少 1s）。
func (l *ipRateLimiter) allow(key string) (bool, int) {
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()

	if now.Sub(l.lastCleanup) >= l.cleanupInterval {
		l.evictStaleLocked(now)
	}

	b, ok := l.buckets[key]
	if !ok {
		if len(l.buckets) >= l.maxEntries {
			l.evictStaleLocked(now)
			if len(l.buckets) >= l.maxEntries {
				return false, 1
			}
		}
		l.buckets[key] = &ipBucket{
			tokens:   l.burst - 1,
			lastSeen: now,
		}
		return true, 0
	}

	elapsed := now.Sub(b.lastSeen).Seconds()
	if elapsed > 0 {
		b.tokens = math.Min(l.burst, b.tokens+elapsed*l.rate)
	}
	b.lastSeen = now

	if b.tokens >= 1 {
		b.tokens -= 1
		return true, 0
	}

	retryAfter := int(math.Ceil((1 - b.tokens) / l.rate))
	if retryAfter < 1 {
		retryAfter = 1
	}
	return false, retryAfter
}

func (l *ipRateLimiter) evictStaleLocked(now time.Time) {
	for k, b := range l.buckets {
		if now.Sub(b.lastSeen) >= l.staleTTL {
			delete(l.buckets, k)
		}
	}
	l.lastCleanup = now
}

// RateLimitByIP 基于客户端 IP 的内存令牌桶限流中间件，超限时返回统一 429/10007 信封。
func RateLimitByIP(ratePerSec float64, burst int) gin.HandlerFunc {
	limiter := newIPRateLimiter(ratePerSec, burst, nil)
	return rateLimitHandler(limiter)
}

func rateLimitHandler(limiter *ipRateLimiter) gin.HandlerFunc {
	return func(c *gin.Context) {
		key := c.ClientIP()
		if key == "" {
			key = "unknown"
		}
		if ok, retryAfter := limiter.allow(key); !ok {
			c.Header("Retry-After", strconv.Itoa(retryAfter))
			response.AbortWithError(c, errno.ErrTooManyRequests)
			return
		}
		c.Next()
	}
}
