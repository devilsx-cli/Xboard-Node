package singbox

import (
	"bytes"
	"context"
	"golang.org/x/time/rate"
	"testing"
)

func TestLimitedWriterPreservesLargeWrites(t *testing.T) {
	var dst bytes.Buffer
	data := bytes.Repeat([]byte("traffic"), 25000)
	writer := RateLimitedWriter{ctx: context.Background(), writer: &dst, limiter: rate.NewLimiter(1e9, 65536)}
	n, err := writer.Write(data)
	if err != nil || n != len(data) || !bytes.Equal(dst.Bytes(), data) {
		t.Fatal("large write lost data", n, err)
	}
}
func TestUnwrappedPacketCountersFollowInboundDirections(t *testing.T) {
	c := trackedPacketConn{us: &userStats{}}
	_, read := c.UnwrapPacketReader()
	_, write := c.UnwrapPacketWriter()
	read[0](123)
	write[0](456)
	if c.us.upload.Load() != 123 || c.us.download.Load() != 456 {
		t.Fatal("inverted packet counters")
	}
}
