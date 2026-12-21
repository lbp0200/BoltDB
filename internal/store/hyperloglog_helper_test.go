package store

// hyperloglog_helper_test.go — Redis 兼容 HLL 的内部结构单元测试。

import (
	"math/rand/v2"
	"testing"
)

// TestHyperLogLogRegisterRoundtrip 验证 6 位寄存器的 set/get 严格互逆。
func TestHyperLogLogRegisterRoundtrip(t *testing.T) {
	t.Parallel()
	regs := make([]byte, hllDenseBytes)
	r := rand.New(rand.NewPCG(1, 2))
	vals := make([]uint8, hllRegisters)
	for i := range hllRegisters {
		v := uint8(r.UintN(64))
		vals[i] = v
		hllSetReg(regs, i, v)
		if got := hllGetReg(regs, i); got != v {
			t.Fatalf("reg %d: set %d get %d", i, v, got)
		}
	}
	// 二次随机覆盖写，确认无旧位残留，且相邻寄存器互不污染。
	for i := range hllRegisters {
		v := uint8(r.UintN(64))
		vals[i] = v
		hllSetReg(regs, i, v)
	}
	for i := range hllRegisters {
		if got := hllGetReg(regs, i); got != vals[i] {
			t.Fatalf("reg %d after overwrite: want %d get %d", i, vals[i], got)
		}
	}
}

// TestHyperLogLogEstimateMatchesRedis 守卫与 Redis 8.2.1 逐值一致的估计。
func TestHyperLogLogEstimateMatchesRedis(t *testing.T) {
	t.Parallel()
	cases := []struct {
		n    int
		want int64
	}{
		{1, 1}, {2, 2}, {3, 3}, {5, 5}, {10, 10}, {100, 100}, {1000, 1008},
	}
	for _, tc := range cases {
		regs := make([]byte, hllDenseBytes)
		for i := 0; i < tc.n; i++ {
			hllAddReg(regs, "e"+itoa(i))
		}
		if got := hllEstimate(regs); got != tc.want {
			t.Errorf("e-prefix n=%d estimate=%d want=%d", tc.n, got, tc.want)
		}
	}
	// 大基数（MLE 区间）以 'u' 前缀复测 Redis 实测值。
	big := []struct {
		n    int
		want int64
	}{{1000, 994}, {5000, 4971}, {10000, 9977}, {50000, 49982}}
	for _, tc := range big {
		regs := make([]byte, hllDenseBytes)
		for i := 0; i < tc.n; i++ {
			hllAddReg(regs, "u"+itoa(i))
		}
		if got := hllEstimate(regs); got != tc.want {
			t.Errorf("u-prefix n=%d estimate=%d want=%d", tc.n, got, tc.want)
		}
	}
}

// TestHyperLogLogParse 校验 HYLL 头/魔数/长度判定。
func TestHyperLogLogParse(t *testing.T) {
	t.Parallel()
	blob := hllNewDenseBlob()
	if _, err := hllParse(blob); err != nil {
		t.Fatalf("valid dense blob rejected: %v", err)
	}
	if _, err := hllParse([]byte("hello")); err != errHLLNotValid {
		t.Fatalf("plain string: want errHLLNotValid got %v", err)
	}
	if _, err := hllParse(nil); err != errHLLNotValid {
		t.Fatalf("empty: want errHLLNotValid got %v", err)
	}
	// 损坏的密集头 + 长度不符 → INVALIDOBJ
	bad := append([]byte(nil), blob...)
	bad = bad[:100]
	if _, err := hllParse(bad); err != errHLLCorrupt {
		t.Fatalf("truncated dense: want errHLLCorrupt got %v", err)
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var b [20]byte
	p := len(b)
	for i > 0 {
		p--
		b[p] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		p--
		b[p] = '-'
	}
	return string(b[p:])
}
