package publication

import (
	"crypto/rand"
	"encoding/binary"
	"math"
	"time"
)

// ComputeBackoff returns a capped exponential full-jitter delay in
// [0, min(capDelay, base * 2^(attempt-1))]. Arithmetic is saturating and never
// overflows even for large attempt counts.
func ComputeBackoff(base, capDelay time.Duration, attempt int, jitterUnit float64) time.Duration {
	if base <= 0 || capDelay <= 0 {
		return 0
	}
	if base > capDelay {
		base = capDelay
	}
	if attempt < 1 {
		attempt = 1
	}
	if jitterUnit < 0 {
		jitterUnit = 0
	}
	if jitterUnit > 1 {
		jitterUnit = 1
	}

	ceiling := base
	for i := 1; i < attempt; i++ {
		if ceiling >= capDelay {
			ceiling = capDelay
			break
		}
		if ceiling > math.MaxInt64/2 {
			ceiling = capDelay
			break
		}
		ceiling *= 2
		if ceiling > capDelay {
			ceiling = capDelay
			break
		}
	}
	delay := time.Duration(float64(ceiling) * jitterUnit)
	if delay < 0 {
		return 0
	}
	if delay > capDelay {
		return capDelay
	}
	return delay
}

func cryptoRandUnit() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0.5
	}
	const maxUint53 = 1 << 53
	v := binary.BigEndian.Uint64(b[:]) >> 11
	return float64(v) / float64(maxUint53)
}
