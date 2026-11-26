package middleware

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"wallpaper-feed/internal/pkg/errno"
)

func TestRateLimitByIP_BurstRefillAndIsolation(t *testing.T) {
	gin.SetMode(gin.TestMode)

	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	limiter := newIPRateLimiter(0.5, 2, func() time.Time { return now }) // 2s 恢复 1 个令牌，突发 2

	r := gin.New()
	r.GET("/ping", rateLimitHandler(limiter), func(c *gin.Context) {
		c.Status(http.StatusOK)
	})

	doReq := func(ip string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/ping", nil)
		req.RemoteAddr = ip + ":12345"
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}

	// 同 IP 前 2 次命中突发配额通过
	for i := 0; i < 2; i++ {
		if rec := doReq("203.0.113.10"); rec.Code != http.StatusOK {
			t.Fatalf("req %d status = %d, want 200", i+1, rec.Code)
		}
	}

	// 第 3 次被限流，返回 429 + Retry-After + 业务码 10007
	rec := doReq("203.0.113.10")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("3rd req status = %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatalf("missing Retry-After header")
	}
	var body struct {
		Code int `json:"code"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	if body.Code != errno.ErrTooManyRequests.Code {
		t.Fatalf("biz code = %d, want %d", body.Code, errno.ErrTooManyRequests.Code)
	}

	// 不同 IP 互相隔离
	if other := doReq("203.0.113.11"); other.Code != http.StatusOK {
		t.Fatalf("other ip status = %d, want 200", other.Code)
	}

	// 经过 2s 恢复 1 个令牌后重新放行
	now = now.Add(2 * time.Second)
	if after := doReq("203.0.113.10"); after.Code != http.StatusOK {
		t.Fatalf("after refill status = %d, want 200", after.Code)
	}
}

func TestIPRateLimiter_MaxEntriesAndEviction(t *testing.T) {
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	limiter := newIPRateLimiter(1, 1, func() time.Time { return now })
	limiter.maxEntries = 2
	limiter.staleTTL = time.Minute

	if ok, _ := limiter.allow("1.1.1.1"); !ok {
		t.Fatalf("ip1 should pass")
	}
	if ok, _ := limiter.allow("2.2.2.2"); !ok {
		t.Fatalf("ip2 should pass")
	}
	// 容量已满且未过期，新 IP 拒绝以防内存被打爆
	if ok, _ := limiter.allow("3.3.3.3"); ok {
		t.Fatalf("ip3 should be rejected when cap reached")
	}

	// 超过 staleTTL 后旧桶被回收，新 IP 可放行
	now = now.Add(2 * time.Minute)
	if ok, _ := limiter.allow("3.3.3.3"); !ok {
		t.Fatalf("ip3 should pass after stale eviction")
	}
}
