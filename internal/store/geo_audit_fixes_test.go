package store

// geo_audit_fixes_test.go — geo 审核报告（docs/audits/geo-code-audit-2026-12-21.md）
// 修复项的 store 层回归守卫（GEO-01 ~ GEO-08）。

import (
	"errors"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/zeebo/assert"
)

// geoExpireAnchorNow 将 zset 的 meta 锚键（TTL 载体）立即置为过期，
// 模拟 TTL 到期后的死键（TYPE_ 与成员键残留）。
func geoExpireAnchorNow(t *testing.T, s *BotreonStore, key string) {
	t.Helper()
	err := s.retryUpdate(func(txn *badger.Txn) error {
		item, err := txn.Get(sortedSetKeyMeta(key))
		if err != nil {
			return err
		}
		val, err := item.ValueCopy(nil)
		if err != nil {
			return err
		}
		e := badger.NewEntry(sortedSetKeyMeta(key), val)
		e.ExpiresAt = uint64(time.Now().Unix()) - 1
		return txn.SetEntry(e)
	}, 30)
	assert.NoError(t, err)
}

func geoAuditSicily(t *testing.T, s *BotreonStore) {
	t.Helper()
	_, err := s.GeoAdd("sicily", []GeoMember{
		{Member: "Palermo", Lat: 38.115556, Lon: 13.361389},
		{Member: "Catania", Lat: 37.502669, Lon: 15.087269},
		{Member: "Agrigento", Lat: 37.798680, Lon: 12.434250},
		{Member: "Napoli", Lat: 40.830000, Lon: 14.249500},
		{Member: "Cagliari", Lat: 39.210000, Lon: 9.110000},
		{Member: "Siracusa-ok", Lat: 38.190000, Lon: 15.280000},
	})
	assert.NoError(t, err)
}

// TestGeoAudit_SortAndCount 守卫 GEO-01/02：ASC/DESC 按距离排序；
// COUNT（无 ANY）取最近 N。
func TestGeoAudit_SortAndCount(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	geoAuditSicily(t, s)

	// ASC：按距离升序（Catania 最近）
	results, err := s.GeoRadius(GeoRadiusOptions{
		Key: "sicily", Lon: 15, Lat: 37, Radius: 1000, Unit: "km", Asc: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, 6, len(results))
	assert.Equal(t, "Catania", results[0].Member)
	assert.Equal(t, "Siracusa-ok", results[1].Member)
	// 距离单调递增
	for i := 1; i < len(results); i++ {
		assert.True(t, results[i-1].DistM <= results[i].DistM)
	}

	// DESC：按距离降序
	results, err = s.GeoRadius(GeoRadiusOptions{
		Key: "sicily", Lon: 15, Lat: 37, Radius: 1000, Unit: "km", Desc: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, "Cagliari", results[0].Member)
	assert.Equal(t, "Catania", results[len(results)-1].Member)

	// COUNT 2 无 ANY：最近 2 个
	results, err = s.GeoRadius(GeoRadiusOptions{
		Key: "sicily", Lon: 15, Lat: 37, Radius: 1000, Unit: "km", Count: 2,
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"Catania", "Siracusa-ok"},
		[]string{results[0].Member, results[1].Member})

	// COUNT 2 + ASC 同上
	results, err = s.GeoSearch(GeoSearchOptions{
		Key: "sicily", CenterLon: 15, CenterLat: 37, Radius: 1000, Unit: "km",
		Count: 2, Asc: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, []string{"Catania", "Siracusa-ok"},
		[]string{results[0].Member, results[1].Member})

	// BYBOX + ASC 也按距离排序
	results, err = s.GeoSearchBox(GeoSearchBoxOptions{
		Key: "sicily", CenterLon: 14, CenterLat: 38, Width: 400, Height: 400,
		Unit: "km", Asc: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, 4, len(results))
	for i := 1; i < len(results); i++ {
		assert.True(t, results[i-1].DistM <= results[i].DistM)
	}

	// ANY + COUNT：不排序（扫描序），仅裁剪
	results, err = s.GeoRadius(GeoRadiusOptions{
		Key: "sicily", Lon: 15, Lat: 37, Radius: 1000, Unit: "km",
		Count: 2, Any: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, 2, len(results))
}

// TestGeoAudit_GeoDistNilOnMissing 守卫 GEO-06：缺失键/成员 → found=false（nil）。
func TestGeoAudit_GeoDistNilOnMissing(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	geoAuditSicily(t, s)

	_, found, err := s.GeoDist("sicily", "nope", "Palermo", "km")
	assert.NoError(t, err)
	assert.False(t, found)
	_, found, err = s.GeoDist("sicily", "Palermo", "nope", "km")
	assert.NoError(t, err)
	assert.False(t, found)
	_, found, err = s.GeoDist("nokey", "a", "b", "km")
	assert.NoError(t, err)
	assert.False(t, found)
	// 过期键 → found=false（直接置 meta 锚过期，模拟 TTL 到期后的死键）
	_, err = s.GeoAdd("exp", []GeoMember{{Member: "m", Lat: 38, Lon: 13}})
	assert.NoError(t, err)
	geoExpireAnchorNow(t, s, "exp")
	_, found, err = s.GeoDist("exp", "m", "m", "km")
	assert.NoError(t, err)
	assert.False(t, found)
	// 正常成员 → found=true
	_, found, err = s.GeoDist("sicily", "Palermo", "Catania", "km")
	assert.NoError(t, err)
	assert.True(t, found)
}

// TestGeoAudit_StoreReplaceSemantics 守卫 GEO-03/04/05：STORE 覆盖语义。
func TestGeoAudit_StoreReplaceSemantics(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	geoAuditSicily(t, s)

	// 空结果 → dest 整键删除（含旧成员与 TYPE_）
	err := s.ZAdd("dst", []ZSetMember{{Member: "old1", Score: 1}, {Member: "old2", Score: 2}})
	assert.NoError(t, err)
	n, err := s.GeoSearchStore(GeoSearchStoreOptions{
		DstKey: "dst", SrcKey: "sicily", CenterLon: 15, CenterLat: 37,
		Radius: 1, Unit: "m",
	})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
	exists, err := s.Exists("dst")
	assert.NoError(t, err)
	assert.False(t, exists)

	// 非空结果 → 覆盖旧成员（非合并）
	err = s.ZAdd("dst2", []ZSetMember{{Member: "old", Score: 1}})
	assert.NoError(t, err)
	n, err = s.GeoSearchStore(GeoSearchStoreOptions{
		DstKey: "dst2", SrcKey: "sicily", CenterLon: 15, CenterLat: 37,
		Radius: 200, Unit: "km",
	})
	assert.NoError(t, err)
	assert.Equal(t, int64(3), n)
	card, err := s.ZCard("dst2")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), card)
	_, ok, err := s.ZScore("dst2", "old")
	assert.NoError(t, err)
	assert.False(t, ok)

	// dst == src：覆盖为结果集（非合并）
	n, err = s.GeoSearchStore(GeoSearchStoreOptions{
		DstKey: "sicily", SrcKey: "sicily", CenterLon: 15, CenterLat: 37,
		Radius: 200, Unit: "km",
	})
	assert.NoError(t, err)
	assert.Equal(t, int64(3), n)
	card, err = s.ZCard("sicily")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), card)

	// 异类型 dest：无条件覆盖
	geoAuditSicily(t, s) // rebuild sicily
	assert.NoError(t, s.Set("str", "v"))
	n, err = s.GeoSearchStore(GeoSearchStoreOptions{
		DstKey: "str", SrcKey: "sicily", CenterLon: 15, CenterLat: 37,
		Radius: 200, Unit: "km",
	})
	assert.NoError(t, err)
	assert.Equal(t, int64(3), n)
	typ, err := s.Type("str")
	assert.NoError(t, err)
	assert.Equal(t, "zset", typ)
	card, err = s.ZCard("str")
	assert.NoError(t, err)
	assert.Equal(t, int64(3), card)
	assert.NoError(t, s.Check())

	// COUNT 取最近 N（GEO-02）
	geoAuditSicily(t, s)
	n, err = s.GeoSearchStore(GeoSearchStoreOptions{
		DstKey: "cnt", SrcKey: "sicily", CenterLon: 15, CenterLat: 37,
		Radius: 1000, Unit: "km", Count: 2, Asc: true,
	})
	assert.NoError(t, err)
	assert.Equal(t, int64(2), n)
	members, err := s.ZRange("cnt", 0, -1)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(members))
}

// TestGeoAudit_GeoAddOptions 守卫 GEO-09/10 相关 store 行为（NX/XX/CH + 尾随参数由
// server 层校验）。此处校验 NX/XX/CH 语义不回归。
func TestGeoAudit_GeoAddOptions(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)

	_, err := s.GeoAddWithOptions("k", GeoAddOptions{},
		[]GeoMember{{Member: "m", Lat: 38, Lon: 13}})
	assert.NoError(t, err)

	// NX：已存在成员不更新
	n, err := s.GeoAddWithOptions("k", GeoAddOptions{NX: true},
		[]GeoMember{{Member: "m", Lat: 39, Lon: 15}})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
	pos, err := s.GeoPos("k", "m")
	assert.NoError(t, err)
	// NX 未更新：坐标仍是 geohash(38,13) 的单元中心（约 38.00）
	assert.True(t, pos[0][0] > 37.99 && pos[0][0] < 38.01)

	// XX：已存在成员更新
	n, err = s.GeoAddWithOptions("k", GeoAddOptions{XX: true},
		[]GeoMember{{Member: "m", Lat: 39, Lon: 15}})
	assert.NoError(t, err)
	pos, err = s.GeoPos("k", "m")
	assert.NoError(t, err)
	assert.True(t, pos[0][0] > 38.9)

	// XX：新成员不添加
	n, err = s.GeoAddWithOptions("k", GeoAddOptions{XX: true},
		[]GeoMember{{Member: "m2", Lat: 39, Lon: 15}})
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
	card, err := s.ZCard("k")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), card)

	// CH：返回新增+更新
	n, err = s.GeoAddWithOptions("k", GeoAddOptions{CH: true},
		[]GeoMember{{Member: "m", Lat: 38, Lon: 13}, {Member: "m3", Lat: 38, Lon: 13}})
	assert.NoError(t, err)
	assert.Equal(t, int64(2), n)
}

// TestGeoAudit_WrongTypeAndExpired 守卫 GEO-06（过期键 GEODIST nil 已测）+
// 全命令异类型 WRONGTYPE 不覆盖。
func TestGeoAudit_WrongTypeAndExpired(t *testing.T) {
	t.Parallel()
	s := setupTestStore(t)
	assert.NoError(t, s.Set("str", "v"))

	_, err := s.GeoAdd("str", []GeoMember{{Member: "m", Lat: 38, Lon: 13}})
	if !errors.Is(err, ErrWrongType) {
		t.Errorf("GeoAdd on string: got %v, want ErrWrongType", err)
	}
	_, err = s.GeoPos("str", "m")
	if !errors.Is(err, ErrWrongType) {
		t.Errorf("GeoPos on string: got %v, want ErrWrongType", err)
	}
	_, err = s.GeoHash("str", "m")
	if !errors.Is(err, ErrWrongType) {
		t.Errorf("GeoHash on string: got %v, want ErrWrongType", err)
	}
	_, _, err = s.GeoDist("str", "a", "b", "km")
	if !errors.Is(err, ErrWrongType) {
		t.Errorf("GeoDist on string: got %v, want ErrWrongType", err)
	}
	_, err = s.GeoRadius(GeoRadiusOptions{Key: "str", Lon: 15, Lat: 37, Radius: 100, Unit: "km"})
	if !errors.Is(err, ErrWrongType) {
		t.Errorf("GeoRadius on string: got %v, want ErrWrongType", err)
	}
	_, err = s.GeoSearch(GeoSearchOptions{
		Key: "str", CenterLon: 15, CenterLat: 37, Radius: 100, Unit: "km",
	})
	if !errors.Is(err, ErrWrongType) {
		t.Errorf("GeoSearch on string: got %v, want ErrWrongType", err)
	}
	got, err := s.Get("str")
	assert.NoError(t, err)
	assert.Equal(t, "v", got)
}
