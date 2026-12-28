package syncapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"
)

func TestRecoveryProbeBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var at []time.Duration
		start := time.Now()
		Poll(ctx, 5*time.Second, func() error {
			at = append(at, time.Since(start))
			switch len(at) {
			case 4:
				return nil
			case 6:
				cancel()
			}
			return temporary
		})
		if len(at) != 6 || at[0] != 0 || at[1] < 500*time.Millisecond || at[1] >= 750*time.Millisecond || at[2] != 5*time.Second || at[3] != 10*time.Second || at[4] != 15*time.Second || at[5] < 15500*time.Millisecond || at[5] >= 15750*time.Millisecond {
			t.Fatalf("incorrect retry budget: %v", at)
		}
	})
}

func TestRecoveryNoProbeOnDenial(t *testing.T) {
	for _, status := range []int{200, 301, 401, 403, 404, 409, 422, 429, 503} {
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if status == 503 {
				w.Header().Set("Retry-After", "10")
			}
			w.WriteHeader(status)
		}))
		var dst struct{}
		err := Get(t.Context(), api.URL, "test", &dst)
		api.Close()
		if err == nil || err == temporary {
			t.Errorf("status %d allowed or accelerated after denial", status)
		}
	}
}
