package store

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

const (
	earthRadiusMeters = 6372797.560856 // Redis geohash_helper.c EARTH_RADIUS_IN_METERS

	// Redis geohash coordinate ranges (EPSG:900913 / Web Mercator):
	// latitude is limited to ±85.05112878, unlike the standard geohash ±90.
	geoLatMin  = -85.05112878
	geoLatMax  = 85.05112878
	geoLongMin = -180.0
	geoLongMax = 180.0
	geoStep    = 26
)

// GeoMember represents a geo member with coordinates
type GeoMember struct {
	Member string
	Lat    float64
	Lon    float64
}

// GeoSearchResult represents a search result with distance
type GeoSearchResult struct {
	Member   string
	Lat      float64
	Lon      float64
	Dist     float64 // formatted distance in the requested unit (WITHDIST/STOREDIST)
	DistM    float64 // raw distance in meters (sorting/COUNT 无 ANY 时取最近 N)
	Hash     string  // Geohash string (standard base32 form, like GEOHASH)
	HashBits uint64  // 52-bit internal geohash (score stored in the zset)
}

// finalizeGeoResults 按 Redis geoRadiusGeneric 的排序/裁剪语义收尾：
//   - COUNT n（无 ANY）或显式 ASC/DESC → 按距离升序排序；
//   - DESC 排序后反转（COUNT n DESC 取最远 n 个）；
//   - ANY 时不排序（保留扫描序），仅裁剪到 count；
//   - 无 COUNT 无方向 → 保持扫描序（geohash 序，与 Redis 未排序时的
//     返回顺序同为非保证顺序）。
func finalizeGeoResults(results []GeoSearchResult, count int, anyOpt, asc, desc bool) []GeoSearchResult {
	if asc || desc || (count > 0 && !anyOpt) {
		sort.SliceStable(results, func(i, j int) bool {
			if results[i].DistM == results[j].DistM {
				return results[i].Member < results[j].Member
			}
			return results[i].DistM < results[j].DistM
		})
		if desc {
			slices.Reverse(results)
		}
	}
	if count > 0 && len(results) > count {
		results = results[:count]
	}
	return results
}

// interleave64 spreads the low 26 bits of x into even bit positions and the
// low 26 bits of y into odd bit positions (Redis geohash.c interleave64).
func interleave64(xlo, ylo uint32) uint64 {
	mask := [5]uint64{
		0x5555555555555555,
		0x3333333333333333,
		0x0F0F0F0F0F0F0F0F,
		0x00FF00FF00FF00FF,
		0x0000FFFF0000FFFF,
	}
	shift := [5]uint{1, 2, 4, 8, 16}
	x := uint64(xlo)
	y := uint64(ylo)
	for i := 4; i >= 0; i-- {
		x = (x | (x << shift[i])) & mask[i]
		y = (y | (y << shift[i])) & mask[i]
	}
	return x | (y << 1)
}

// deinterleave64 reverses interleave64, returning the latitude bits in x and
// the longitude bits in y.
func deinterleave64(interleaved uint64) (x, y uint32) {
	mask := [6]uint64{
		0x5555555555555555,
		0x3333333333333333,
		0x0F0F0F0F0F0F0F0F,
		0x00FF00FF00FF00FF,
		0x0000FFFF0000FFFF,
		0x00000000FFFFFFFF,
	}
	shift := [6]uint{0, 1, 2, 4, 8, 16}
	xv := interleaved
	yv := interleaved >> 1
	for i := range 6 {
		xv = (xv | (xv >> shift[i])) & mask[i]
		yv = (yv | (yv >> shift[i])) & mask[i]
	}
	return uint32(xv), uint32(yv)
}

// encodeGeoHash encodes latitude and longitude into the 52-bit geohash Redis
// stores as the zset score (WGS84/Web-Mercator lat range ±85.05112878).
// Out-of-range coordinates are clamped.
func encodeGeoHash(lat, lon float64) uint64 {
	if math.IsNaN(lat) {
		lat = geoLatMin
	}
	if math.IsNaN(lon) {
		lon = geoLongMin
	}
	lat = math.Max(geoLatMin, math.Min(geoLatMax, lat))
	lon = math.Max(geoLongMin, math.Min(geoLongMax, lon))
	scale := float64(uint64(1) << geoStep)
	latOffset := (lat - geoLatMin) / (geoLatMax - geoLatMin) * scale
	lonOffset := (lon - geoLongMin) / (geoLongMax - geoLongMin) * scale
	return interleave64(uint32(latOffset), uint32(lonOffset))
}

// DecodeGeoHash decodes a 52-bit Redis geohash back to the center of its cell.
// Arithmetic matches Redis geohashDecode + geohashDecodeAreaToLongLat
// (min/max bounds then midpoint) so floating results are bit-identical.
func DecodeGeoHash(hash uint64) (lat, lon float64) {
	latBits, lonBits := deinterleave64(hash)
	scale := float64(uint64(1) << geoStep)
	latMin := geoLatMin + float64(latBits)/scale*(geoLatMax-geoLatMin)
	latMax := geoLatMin + float64(latBits+1)/scale*(geoLatMax-geoLatMin)
	lonMin := geoLongMin + float64(lonBits)/scale*(geoLongMax-geoLongMin)
	lonMax := geoLongMin + float64(lonBits+1)/scale*(geoLongMax-geoLongMin)
	return (latMin + latMax) / 2, (lonMin + lonMax) / 2
}

// DecodeLatLonBits decodes a bit value within [min,max] over totalBits.
// Kept exported for compatibility with existing tests/helpers.
func DecodeLatLonBits(bits uint64, min, max float64, totalBits uint) float64 {
	scale := math.Pow(2, float64(totalBits))
	low, high := min, max
	// The legacy helper performed binary search over the bit pattern; retain
	// the center-of-cell calculation used by geohash decoding.
	offset := (float64(bits) + 0.5) / scale
	return low + offset*(high-low)
}

// geoHashToString formats a 52-bit internal geohash the way Redis' GEOHASH
// command does: decode the cell center, re-encode it with the standard ±90
// latitude ranges, and emit 11 base32 chars with a fixed trailing '0'.
func geoHashToString(hash uint64) string {
	const base32Chars = "0123456789bcdefghjkmnpqrstuvwxyz"
	lat, lon := DecodeGeoHash(hash)
	scale := float64(uint64(1) << geoStep)
	latOffset := (lat + 90) / 180 * scale
	lonOffset := (lon + 180) / 360 * scale
	std := interleave64(uint32(latOffset), uint32(lonOffset))
	var result strings.Builder
	for i := range 10 {
		idx := (std >> uint(52-(i+1)*5)) & 0x1f
		result.WriteByte(base32Chars[idx])
	}
	// Redis pads the 11th character with zero (only 52 of 55 bits are used).
	result.WriteByte(base32Chars[0])
	return result.String()
}

// calculateDistance calculates distance between two points using Haversine formula
func calculateDistance(lat1, lon1, lat2, lon2 float64) float64 {
	lat1Rad := lat1 * math.Pi / 180
	lat2Rad := lat2 * math.Pi / 180
	deltaLat := (lat2 - lat1) * math.Pi / 180
	deltaLon := (lon2 - lon1) * math.Pi / 180

	a := math.Sin(deltaLat/2)*math.Sin(deltaLat/2) +
		math.Cos(lat1Rad)*math.Cos(lat2Rad)*
			math.Sin(deltaLon/2)*math.Sin(deltaLon/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
	return earthRadiusMeters * c
}

// GeoAdd adds geographic locations to a sorted set
// GeoAddOptions 携带 GEOADD 的可选参数（Redis 语义）。
// NX: 仅添加不更新；XX: 仅更新不添加；CH: 返回添加+更新总数（默认仅返回新增数）。
type GeoAddOptions struct {
	NX bool
	XX bool
	CH bool
}

func (s *BotreonStore) GeoAdd(key string, members []GeoMember) (int64, error) {
	return s.GeoAddWithOptions(key, GeoAddOptions{}, members)
}

// GeoAddWithOptions 实现带选项的 GEOADD（NX/XX/CH）。
// GEO 键与普通 zset 共用同一存储：TYPE_ = zset，score = 52-bit geohash，
// 因此 Z* 命令可直接操作 GEO 键（与 Redis 一致）。
func (s *BotreonStore) GeoAddWithOptions(key string, opts GeoAddOptions, members []GeoMember) (int64, error) {
	zMembers := make([]ZSetMember, len(members))
	for i, m := range members {
		zMembers[i] = ZSetMember{
			Member: m.Member,
			Score:  float64(encodeGeoHash(m.Lat, m.Lon)),
		}
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var added int64
	var addedNew bool
	err := s.retryUpdate(func(txn *badger.Txn) error {
		added = 0
		addedNew = false
		changed, newMember, err := s.zAddMembersInTxnOpts(
			txn,
			key,
			ZAddOptions{NX: opts.NX, XX: opts.XX, CH: opts.CH},
			zMembers,
		)
		if err != nil {
			return err
		}
		added = changed
		addedNew = newMember
		return nil
	}, 20, geoaddPropagateArgs(key, opts, members))
	if err == nil && addedNew {
		s.notifyBlockingZPop(key)
	}
	s.markZSetDirty(key)
	return added, err
}

// GeoPos returns the positions of all members
func (s *BotreonStore) GeoPos(key string, members ...string) ([][2]float64, error) {
	results := [][2]float64{}
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, key)
		if err != nil {
			return err
		}
		if !readable {
			for range members {
				results = append(results, [2]float64{})
			}
			return nil
		}
		for _, member := range members {
			hash, ok, err := geoMemberHashInTxn(txn, key, member)
			if err != nil {
				return err
			}
			if !ok {
				results = append(results, [2]float64{})
				continue
			}
			lat, lon := DecodeGeoHash(hash)
			results = append(results, [2]float64{lat, lon})
		}
		return nil
	})
	return results, err
}

// GeoHash returns the geohash strings for members
func (s *BotreonStore) GeoHash(key string, members ...string) ([]string, error) {
	results := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, key)
		if err != nil {
			return err
		}
		if !readable {
			for range members {
				results = append(results, "")
			}
			return nil
		}
		for _, member := range members {
			hash, ok, err := geoMemberHashInTxn(txn, key, member)
			if err != nil {
				return err
			}
			if !ok {
				results = append(results, "")
				continue
			}
			results = append(results, geoHashToString(hash))
		}
		return nil
	})
	return results, err
}

// GeoDist calculates the distance between two members. Returns
// found=false when the key or either member is missing (Redis replies nil
// bulk, not an error).
func (s *BotreonStore) GeoDist(key, member1, member2, unit string) (float64, bool, error) {
	var dist float64
	found := false
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, key)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		hash1, ok1, err := geoMemberHashInTxn(txn, key, member1)
		if err != nil {
			return err
		}
		if !ok1 {
			return nil
		}
		lat1, lon1 := DecodeGeoHash(hash1)

		hash2, ok2, err := geoMemberHashInTxn(txn, key, member2)
		if err != nil {
			return err
		}
		if !ok2 {
			return nil
		}
		lat2, lon2 := DecodeGeoHash(hash2)

		dist = calculateDistance(
			lat1,
			lon1,
			lat2,
			lon2,
		)

		// Convert unit
		switch strings.ToUpper(unit) {
		case "M", "":
			// meters, default
		case "KM":
			dist /= 1000
		case "MI":
			dist /= 1609.34
		case "FT":
			dist /= 0.3048
		default:
			return fmt.Errorf("unsupported unit: %s", unit)
		}
		found = true
		return nil
	})

	return dist, found, err
}

// geoHashToBoundingBox returns the lat/lon bounds of a 52-bit geohash cell.
func geoHashToBoundingBox(hash uint64) (minLat, maxLat, minLon, maxLon float64) {
	latBits, lonBits := deinterleave64(hash)
	scale := float64(uint64(1) << geoStep)
	minLat = geoLatMin + float64(latBits)/scale*(geoLatMax-geoLatMin)
	maxLat = geoLatMin + float64(latBits+1)/scale*(geoLatMax-geoLatMin)
	minLon = geoLongMin + float64(lonBits)/scale*(geoLongMax-geoLongMin)
	maxLon = geoLongMin + float64(lonBits+1)/scale*(geoLongMax-geoLongMin)
	return minLat, maxLat, minLon, maxLon
}

// expandBoundingBoxOptions holds parameters for expandBoundingBox.
type expandBoundingBoxOptions struct {
	MinLat       float64
	MaxLat       float64
	MinLon       float64
	MaxLon       float64
	RadiusMeters float64
}

// expandBoundingBox expands a bounding box to include adjacent areas
func expandBoundingBox(opts expandBoundingBoxOptions) (newMinLat, newMaxLat, newMinLon, newMaxLon float64) {
	minLat := opts.MinLat
	maxLat := opts.MaxLat
	minLon := opts.MinLon
	maxLon := opts.MaxLon
	radiusMeters := opts.RadiusMeters
	// Convert radius to degrees (approximate)
	latDelta := radiusMeters / earthRadiusMeters * 180 / math.Pi
	lonDelta := radiusMeters / (earthRadiusMeters * math.Cos(minLat*math.Pi/180)) * 180 / math.Pi

	newMinLat = minLat - latDelta
	newMaxLat = maxLat + latDelta
	newMinLon = minLon - lonDelta
	newMaxLon = maxLon + lonDelta

	// Clamp to valid ranges
	if newMinLat < -90 {
		newMinLat = -90
	}
	if newMaxLat > 90 {
		newMaxLat = 90
	}
	if newMinLon < -180 {
		newMinLon = -180
	}
	if newMaxLon > 180 {
		newMaxLon = 180
	}

	return
}

func convertGeoRadiusToMeters(radius float64, unit string) float64 {
	radiusM := radius
	switch strings.ToUpper(unit) {
	case "M", "":
		// meters
	case "KM":
		radiusM *= 1000
	case "MI":
		radiusM *= 1609.34
	case "FT":
		radiusM *= 0.3048
	}
	return radiusM
}

func formatGeoDistance(distM float64, unit string) float64 {
	switch strings.ToUpper(unit) {
	case "M", "":
		return distM
	case "KM":
		return distM / 1000
	case "MI":
		return distM / 1609.34
	case "FT":
		return distM / 0.3048
	default:
		return distM
	}
}

// geoRadiusInTxnOptions holds parameters for geoRadiusInTxn.
type geoRadiusInTxnOptions struct {
	S         *BotreonStore
	Txn       *badger.Txn
	Key       string
	Lon       float64
	Lat       float64
	RadiusM   float64
	Unit      string
	WithDist  bool
	WithHash  bool
	WithCoord bool
}

// geoRadiusInTxn searches geo members within radius inside an open transaction.
// It returns ALL matches in scan (geohash score) order; callers apply
// sorting/COUNT trimming via finalizeGeoResults.
func geoRadiusInTxn(options geoRadiusInTxnOptions) ([]GeoSearchResult, error) {
	s := options.S
	txn := options.Txn
	key := options.Key
	lon := options.Lon
	lat := options.Lat
	radiusM := options.RadiusM
	unit := options.Unit
	withDist := options.WithDist
	withHash := options.WithHash
	withCoord := options.WithCoord
	readable, err := s.zsetReadableInTxn(txn, key)
	if err != nil {
		return nil, err
	}
	if !readable {
		return []GeoSearchResult{}, nil
	}

	centerHash := encodeGeoHash(lat, lon)
	minLat, maxLat, minLon, maxLon := geoHashToBoundingBox(centerHash)
	minLat, maxLat, minLon, maxLon = expandBoundingBox(expandBoundingBoxOptions{
		MinLat:       minLat,
		MaxLat:       maxLat,
		MinLon:       minLon,
		MaxLon:       maxLon,
		RadiusMeters: radiusM,
	})
	minScore := float64(encodeGeoHash(minLat, minLon))
	maxScore := float64(encodeGeoHash(maxLat, maxLon))

	opts := badger.DefaultIteratorOptions
	prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(key+sortedSetIndex))
	opts.Prefix = prefix
	opts.PrefetchValues = false

	it := txn.NewIterator(opts)
	defer it.Close()

	results := []GeoSearchResult{}
	var scanCount int64
	// prefix 来自 keyBadgerGet（append 构造，cap 可能大于 len），
	// 直接 append 会与其共享底层数组（zsetIndexSeekKey 内部复制豁免）。
	startKey := zsetIndexSeekKey(prefix, minScore)
	for it.Seek(startKey); it.ValidForPrefix(prefix); it.Next() {
		scanCount++
		if err := s.checkScanBudget(scanCount); err != nil {
			return nil, err
		}
		score, member, _, ok := parseZSetIndexKey(it.Item().Key(), prefix)
		if !ok {
			continue
		}
		// 上界裁剪：超过扩展后的 geohash 范围则停止扫描
		if score > maxScore {
			break
		}
		memberHash := score
		memberLat, memberLon := DecodeGeoHash(uint64(memberHash))

		dist := calculateDistance(
			lat,
			lon,
			memberLat,
			memberLon,
		)
		if dist > radiusM {
			continue
		}

		result := GeoSearchResult{
			Member: member,
			Lat:    memberLat,
			Lon:    memberLon,
			DistM:  dist,
		}

		if withDist {
			result.Dist = formatGeoDistance(dist, unit)
		}
		if withHash {
			result.HashBits = uint64(memberHash)
			result.Hash = geoHashToString(uint64(memberHash))
		}
		if withCoord {
			result.Lat = memberLat
			result.Lon = memberLon
		}

		results = append(results, result)
	}
	return results, nil
}

// GeoRadiusOptions holds parameters for GeoRadius.
type GeoRadiusOptions struct {
	Key       string
	Lon       float64
	Lat       float64
	Radius    float64
	Unit      string
	Count     int
	Any       bool
	Asc       bool
	Desc      bool
	WithDist  bool
	WithHash  bool
	WithCoord bool
}

// GeoRadius searches for members within a radius
func (s *BotreonStore) GeoRadius(opts GeoRadiusOptions) ([]GeoSearchResult, error) {
	key := opts.Key
	lon := opts.Lon
	lat := opts.Lat
	radius := opts.Radius
	unit := opts.Unit
	count := opts.Count
	withDist := opts.WithDist
	withHash := opts.WithHash
	withCoord := opts.WithCoord
	radiusM := convertGeoRadiusToMeters(radius, unit)
	results := []GeoSearchResult{}
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		results, err = geoRadiusInTxn(geoRadiusInTxnOptions{
			S:         s,
			Txn:       txn,
			Key:       key,
			Lon:       lon,
			Lat:       lat,
			RadiusM:   radiusM,
			Unit:      unit,
			WithDist:  withDist,
			WithHash:  withHash,
			WithCoord: withCoord,
		})
		return err
	})
	results = finalizeGeoResults(results, count, opts.Any, opts.Asc, opts.Desc)
	return results, err
}

// geoBoxInTxnOptions holds parameters for geoBoxInTxn.
type geoBoxInTxnOptions struct {
	S         *BotreonStore
	Txn       *badger.Txn
	Key       string
	Lon       float64
	Lat       float64
	WidthM    float64
	HeightM   float64
	Unit      string
	WithDist  bool
	WithHash  bool
	WithCoord bool
}

// geoBoxInTxn searches geo members inside an axis-aligned bounding box
// and returns ALL matches in scan order (callers finalize).
// (Redis GEOSEARCH BYBOX semantics). The box is centered at (lon, lat) and
// spans widthM × heightM meters; its edges stay axis-aligned in lon/lat space
// (unlike a circle). A member is returned when its decoded coordinates fall
// within [lat±halfLat] and its longitude is within halfLon of the center.
//
// The scan walks every zset index entry of the key and filters in memory:
// the geohash score is not space-contiguous, so a score-range seek cannot
// bound a rectangular box the way it can bound a circle.
func geoBoxInTxn(options geoBoxInTxnOptions) ([]GeoSearchResult, error) {
	s := options.S
	txn := options.Txn
	key := options.Key
	lon := options.Lon
	lat := options.Lat
	widthM := options.WidthM
	heightM := options.HeightM
	unit := options.Unit
	withDist := options.WithDist
	withHash := options.WithHash
	readable, err := s.zsetReadableInTxn(txn, key)
	if err != nil {
		return nil, err
	}
	if !readable {
		return []GeoSearchResult{}, nil
	}

	// Box edges in degrees. halfLon converts the width to degrees at the
	// center latitude's meridian length (Redis normalizes to center lat).
	halfLatDeg := (heightM / 2) / earthRadiusMeters * 180 / math.Pi
	halfLonDeg := (widthM / 2) / (earthRadiusMeters * math.Cos(lat*math.Pi/180)) * 180 / math.Pi
	minLat, maxLat := lat-halfLatDeg, lat+halfLatDeg

	results := []GeoSearchResult{}
	var scanCount int64
	prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(key+sortedSetIndex))
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	opts.PrefetchValues = false
	it := txn.NewIterator(opts)
	defer it.Close()
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		scanCount++
		if err := s.checkScanBudget(scanCount); err != nil {
			return nil, err
		}
		score, member, _, ok := parseZSetIndexKey(it.Item().Key(), prefix)
		if !ok {
			continue
		}
		memberLat, memberLon := DecodeGeoHash(uint64(score))
		if memberLat < minLat || memberLat > maxLat {
			continue
		}
		// Longitude via wrap-around distance: equivalent to the plain
		// [lon±halfLon] interval when the box does not straddle the
		// antimeridian, and correct when it does.
		wrapDist := math.Abs(memberLon - lon)
		if wrapDist > 180 {
			wrapDist = 360 - wrapDist
		}
		if wrapDist > halfLonDeg {
			continue
		}
		// WITHDIST: Redis reports distance from the box center (haversine).
		dist := calculateDistance(
			lat,
			lon,
			memberLat,
			memberLon,
		)
		result := GeoSearchResult{
			Member: member,
			Lat:    memberLat,
			Lon:    memberLon,
			DistM:  dist,
		}
		if withDist {
			result.Dist = formatGeoDistance(dist, unit)
		}
		if withHash {
			result.HashBits = uint64(score)
			result.Hash = geoHashToString(uint64(score))
		}
		results = append(results, result)
	}
	return results, nil
}

// GeoSearchOptions holds parameters for GeoSearch.
type GeoSearchOptions struct {
	Key       string
	CenterLon float64
	CenterLat float64
	Radius    float64
	Unit      string
	Count     int
	Any       bool
	Asc       bool
	Desc      bool
	WithDist  bool
	WithHash  bool
	WithCoord bool
}

// GeoSearch searches for members by various criteria.
func (s *BotreonStore) GeoSearch(opts GeoSearchOptions) ([]GeoSearchResult, error) {
	return s.GeoRadius(GeoRadiusOptions{
		Key:       opts.Key,
		Lon:       opts.CenterLon,
		Lat:       opts.CenterLat,
		Radius:    opts.Radius,
		Unit:      opts.Unit,
		Count:     opts.Count,
		Any:       opts.Any,
		Asc:       opts.Asc,
		Desc:      opts.Desc,
		WithDist:  opts.WithDist,
		WithHash:  opts.WithHash,
		WithCoord: opts.WithCoord,
	})
}

// GeoSearchBoxOptions holds parameters for GeoSearchBox.
type GeoSearchBoxOptions struct {
	Key       string
	CenterLon float64
	CenterLat float64
	Width     float64
	Height    float64
	Unit      string
	Count     int
	Any       bool
	Asc       bool
	Desc      bool
	WithDist  bool
	WithHash  bool
	WithCoord bool
}

// GeoSearchBox searches for members inside a BYBOX rectangle centered at
// (centerLon, centerLat) with the given width/height in the given unit.
func (s *BotreonStore) GeoSearchBox(opts GeoSearchBoxOptions) ([]GeoSearchResult, error) {
	widthM := convertGeoRadiusToMeters(opts.Width, opts.Unit)
	heightM := convertGeoRadiusToMeters(opts.Height, opts.Unit)
	results := []GeoSearchResult{}
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		results, err = geoBoxInTxn(geoBoxInTxnOptions{
			S:         s,
			Txn:       txn,
			Key:       opts.Key,
			Lon:       opts.CenterLon,
			Lat:       opts.CenterLat,
			WidthM:    widthM,
			HeightM:   heightM,
			Unit:      opts.Unit,
			WithDist:  opts.WithDist,
			WithHash:  opts.WithHash,
			WithCoord: opts.WithCoord,
		})
		return err
	})
	results = finalizeGeoResults(results, opts.Count, opts.Any, opts.Asc, opts.Desc)
	return results, err
}

// GeoSearchStoreOptions holds parameters for GeoSearchStore.
type GeoSearchStoreOptions struct {
	DstKey    string
	SrcKey    string
	CenterLon float64
	CenterLat float64
	Radius    float64
	Unit      string
	Count     int
	Any       bool
	Asc       bool
	Desc      bool
	StoreDist bool
	Shape     string
	BoxHeight float64
}

// geoStoreReplaceInTxn 以「覆盖」语义重写 dst（GEO-04/05）：
//   - dst 为任意存活/死键类型（string/hash/list/set/zset/...）都先清扫旧数据
//     （Redis STORE 系列无条件覆盖目标键，不因异类型报 WRONGTYPE）；
//   - members 为空 → dst 整键删除（空结果不保留旧内容）。
func (s *BotreonStore) geoStoreReplaceInTxn(txn *badger.Txn, dstKey string, members []ZSetMember) error {
	_, dstType, err := s.keyIsAliveInTxn(txn, dstKey)
	if err != nil {
		return err
	}
	if dstType != "" && dstType != KeyTypeSortedSet {
		if err := purgeContainerDataInTxn(txn, s, dstKey, dstType); err != nil {
			return err
		}
	}
	if err := s.zSetDelInTxn(txn, dstKey); err != nil {
		return err
	}
	if len(members) == 0 {
		return nil
	}
	_, err = s.zAddMembersInTxn(txn, dstKey, members)
	return err
}

// GeoSearchStore searches and stores results to a destination key.
// shape selects the search geometry: "RADIUS" (circle) or "BOX" (BYBOX, where
// radius carries the box width and boxHeight carries the box height).
func (s *BotreonStore) GeoSearchStore(opts GeoSearchStoreOptions) (int64, error) {
	dstKey := opts.DstKey
	srcKey := opts.SrcKey
	centerLon := opts.CenterLon
	centerLat := opts.CenterLat
	radius := opts.Radius
	unit := opts.Unit
	count := opts.Count
	storeDist := opts.StoreDist
	shape := opts.Shape
	boxHeight := opts.BoxHeight
	unlock := s.keyLockMgr.LockMulti([]string{dstKey, srcKey})
	defer unlock()
	radiusM := convertGeoRadiusToMeters(radius, unit)
	var added int64
	var addedNewMember bool
	err := s.retryUpdate(func(txn *badger.Txn) error {
		added = 0
		addedNewMember = false
		var results []GeoSearchResult
		var err error
		if shape == "BOX" {
			heightM := convertGeoRadiusToMeters(boxHeight, unit)
			results, err = geoBoxInTxn(geoBoxInTxnOptions{
				S:         s,
				Txn:       txn,
				Key:       srcKey,
				Lon:       centerLon,
				Lat:       centerLat,
				WidthM:    radiusM,
				HeightM:   heightM,
				Unit:      unit,
				WithDist:  storeDist,
				WithHash:  false,
				WithCoord: false,
			})
		} else {
			results, err = geoRadiusInTxn(geoRadiusInTxnOptions{
				S:         s,
				Txn:       txn,
				Key:       srcKey,
				Lon:       centerLon,
				Lat:       centerLat,
				RadiusM:   radiusM,
				Unit:      unit,
				WithDist:  storeDist,
				WithHash:  false,
				WithCoord: false,
			})
		}
		if err != nil {
			return err
		}
		// COUNT（无 ANY）取最近 N；ASC/DESC 排序（GEO-01/02）
		results = finalizeGeoResults(results, count, opts.Any, opts.Asc, opts.Desc)

		members := make([]ZSetMember, 0, len(results))
		for _, result := range results {
			if storeDist {
				members = append(members, ZSetMember{Member: result.Member, Score: result.Dist})
				continue
			}
			hash := encodeGeoHash(result.Lat, result.Lon)
			members = append(members, ZSetMember{Member: result.Member, Score: float64(hash)})
		}

		// 覆盖语义：dst 任意旧类型/旧成员被清扫；空结果整键删除（GEO-03/04/05）
		if err := s.geoStoreReplaceInTxn(txn, dstKey, members); err != nil {
			return err
		}
		added = int64(len(members))
		addedNewMember = len(members) > 0
		return nil
	}, 20, func() []byte {
		// D4 全重放：GEOSEARCHSTORE dst src FROMLONLAT <lon> <lat>
		// BYRADIUS <r> <unit> 或 BYBOX <w> <h> <unit>——[COUNT <n>] [STOREDIST]
		args := make([][]byte, 0, 10)
		args = append(
			args,
			[]byte("GEOSEARCHSTORE"),
			[]byte(dstKey),
			[]byte(srcKey),
			[]byte("FROMLONLAT"),
			[]byte(strconv.FormatFloat(
				centerLon,
				'f',
				-1,
				64,
			)),
			[]byte(strconv.FormatFloat(
				centerLat,
				'f',
				-1,
				64,
			)),
		)
		if shape == "BOX" {
			args = append(
				args,
				[]byte("BYBOX"),
				[]byte(strconv.FormatFloat(
					radius,
					'f',
					-1,
					64,
				)),
				[]byte(strconv.FormatFloat(
					boxHeight,
					'f',
					-1,
					64,
				)),
				[]byte(unit),
			)
		} else {
			args = append(
				args,
				[]byte("BYRADIUS"),
				[]byte(strconv.FormatFloat(
					radius,
					'f',
					-1,
					64,
				)),
				[]byte(unit),
			)
		}
		if count > 0 {
			args = append(args, []byte("COUNT"), []byte(strconv.Itoa(count)))
			if opts.Any {
				args = append(args, []byte("ANY"))
			}
		}
		if opts.Desc {
			args = append(args, []byte("DESC"))
		}
		if storeDist {
			args = append(args, []byte("STOREDIST"))
		}
		return encodePropagateCommand(args...)
	}())
	if err == nil {
		s.markZSetDirty(dstKey)
	}
	if err == nil && addedNewMember {
		s.notifyBlockingZPop(dstKey)
	}
	return added, err
}

// extractMembers extracts member names from results.
//
//nolint:unused // used by geospatial_helper_test.go; linter skips _test.go
func extractMembers(results []GeoSearchResult) []string {
	members := make([]string, len(results))
	for i, r := range results {
		members[i] = r.Member
	}
	return members
}

// GeoDel removes members from a geo set
func (s *BotreonStore) GeoDel(key, member string) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		_, err := s.zRemMemberInTxn(txn, key, member)
		return err
	}, 20, encodePropagateCommand([]byte("ZREM"), []byte(key), []byte(member)))
	if err == nil {
		s.markZSetDirty(key)
	}
	return err
}

// GeoRadiusByMemberOptions holds parameters for GeoRadiusByMember.
type GeoRadiusByMemberOptions struct {
	Key       string
	Member    string
	Radius    float64
	Unit      string
	Count     int
	Any       bool
	Asc       bool
	Desc      bool
	WithDist  bool
	WithHash  bool
	WithCoord bool
}

// GeoRadiusByMember searches for members near a member
func (s *BotreonStore) GeoRadiusByMember(opts GeoRadiusByMemberOptions) ([]GeoSearchResult, error) {
	key := opts.Key
	member := opts.Member
	radius := opts.Radius
	unit := opts.Unit
	count := opts.Count
	withDist := opts.WithDist
	withHash := opts.WithHash
	withCoord := opts.WithCoord
	radiusM := convertGeoRadiusToMeters(radius, unit)
	results := []GeoSearchResult{}
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, key)
		if err != nil {
			return err
		}
		if !readable {
			return fmt.Errorf("member not found: %s", member)
		}
		hash, ok, err := geoMemberHashInTxn(txn, key, member)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("member not found: %s", member)
		}
		lat, lon := DecodeGeoHash(hash)
		results, err = geoRadiusInTxn(geoRadiusInTxnOptions{
			S:         s,
			Txn:       txn,
			Key:       key,
			Lon:       lon,
			Lat:       lat,
			RadiusM:   radiusM,
			Unit:      unit,
			WithDist:  withDist,
			WithHash:  withHash,
			WithCoord: withCoord,
		})
		if err == nil {
			results = finalizeGeoResults(results, count, opts.Any, opts.Asc, opts.Desc)
		}
		return err
	})
	return results, err
}

// geoAllPositionsInTxn returns lat/lon for every member in one transaction.
func (s *BotreonStore) geoAllPositionsInTxn(txn *badger.Txn, key string) (map[string][2]float64, error) {
	readable, err := s.zsetReadableInTxn(txn, key)
	if err != nil {
		return nil, err
	}
	if !readable {
		return map[string][2]float64{}, nil
	}

	opts := badger.DefaultIteratorOptions
	prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(key+sortedSetIndex))
	opts.Prefix = prefix
	opts.PrefetchValues = false

	it := txn.NewIterator(opts)
	defer it.Close()

	result := make(map[string][2]float64)
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		score, member, _, ok := parseZSetIndexKey(it.Item().Key(), prefix)
		if !ok {
			continue
		}
		lat, lon := DecodeGeoHash(uint64(score))
		result[member] = [2]float64{lat, lon}
	}
	return result, nil
}

// GeoMembers returns all members in a geo set
func (s *BotreonStore) GeoMembers(key string) ([]string, error) {
	members := []string{}
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, key)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		opts := badger.DefaultIteratorOptions
		prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(key+sortedSetIndex))
		opts.Prefix = prefix
		opts.PrefetchValues = false

		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			_, member, _, ok := parseZSetIndexKey(it.Item().Key(), prefix)
			if ok {
				members = append(members, member)
			}
		}
		return nil
	})
	return members, err
}

// GeoCard returns the number of members in a geo set
func (s *BotreonStore) GeoCard(key string) (int64, error) {
	var count int64
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, key)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		item, err := txn.Get(sortedSetKeyMeta(key))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			meta, err := decodeMeta(val)
			if err != nil {
				return err
			}
			count = meta.Card
			return nil
		})
	})
	return count, err
}

// GeoRemove removes multiple members from a geo set in one transaction.
func (s *BotreonStore) GeoRemove(key string, members ...string) (int64, error) {
	if len(members) == 0 {
		return 0, nil
	}
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	var removed int64
	err := s.retryUpdate(func(txn *badger.Txn) error {
		removed = 0 // reset each attempt; stale value must not survive conflict retry
		for _, member := range members {
			n, err := s.zRemMemberInTxn(txn, key, member)
			if err != nil {
				return err
			}
			removed += n
		}
		return nil
	}, 20, encodePropagateStringArgs([]byte("ZREM"), append([]string{key}, members...)))
	if err == nil {
		s.markZSetDirty(key)
	}
	return removed, err
}

// GetHash returns the geohash for a member
func (s *BotreonStore) GeoGetHash(key, member string) (string, error) {
	hashes, err := s.GeoHash(key, member)
	if err != nil {
		return "", err
	}
	if len(hashes) == 0 {
		return "", nil
	}
	return hashes[0], nil
}

// GetAllGeoHashes returns geohashes for all members
func (s *BotreonStore) GeoGetAllHashes(key string) (map[string]string, error) {
	result := make(map[string]string)
	err := s.db.View(func(txn *badger.Txn) error {
		readable, err := s.zsetReadableInTxn(txn, key)
		if err != nil {
			return err
		}
		if !readable {
			return nil
		}
		opts := badger.DefaultIteratorOptions
		prefix := keyBadgerGet(prefixKeySortedSetBytes, []byte(key+sortedSetIndex))
		opts.Prefix = prefix
		opts.PrefetchValues = false

		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			score, member, _, ok := parseZSetIndexKey(it.Item().Key(), prefix)
			if !ok {
				continue
			}
			result[member] = geoHashToString(uint64(score))
		}
		return nil
	})
	return result, err
}

// GetAllGeoPositions returns positions for all members
func (s *BotreonStore) GeoGetAllPositions(key string) (map[string][2]float64, error) {
	result := map[string][2]float64{}
	err := s.db.View(func(txn *badger.Txn) error {
		var err error
		result, err = s.geoAllPositionsInTxn(txn, key)
		return err
	})
	return result, err
}

// GetAllGeoDistances calculates distances between all pairs
func (s *BotreonStore) GeoGetAllDistances(key string, fromMember string, unit string) (map[string]float64, error) {
	result := make(map[string]float64)
	err := s.db.View(func(txn *badger.Txn) error {
		positions, err := s.geoAllPositionsInTxn(txn, key)
		if err != nil {
			return err
		}
		fromPos, ok := positions[fromMember]
		if !ok {
			return fmt.Errorf("member not found: %s", fromMember)
		}
		for member, pos := range positions {
			if member == fromMember {
				continue
			}
			dist := calculateDistance(
				fromPos[0],
				fromPos[1],
				pos[0],
				pos[1],
			)
			result[member] = formatGeoDistance(dist, unit)
		}
		return nil
	})
	return result, err
}

// geoMemberHashInTxn reads a geo member's stored geohash from the shared zset
// data key. Returns ok=false when the member does not exist.
func geoMemberHashInTxn(txn *badger.Txn, key, member string) (uint64, bool, error) {
	item, err := txn.Get(sortedSetKeyMember(key, member))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	var raw []byte
	if err := item.Value(func(val []byte) error {
		raw = append(raw[:0], val...)
		return nil
	}); err != nil {
		return 0, false, err
	}
	score, _ := decodeDataValue(raw)
	return scoreToGeoHash(score), true, nil
}

// scoreToGeoHash converts a zset score back to a 52-bit geohash, clamping
// out-of-range values (e.g. a plain ZADD score) instead of producing
// implementation-defined float-to-uint conversions.
func scoreToGeoHash(score float64) uint64 {
	if math.IsNaN(score) || score <= 0 {
		return 0
	}
	const maxGeoHash = (uint64(1) << 52) - 1
	if score >= float64(maxGeoHash) {
		return maxGeoHash
	}
	return uint64(score)
}

// geoaddPropagateArgs builds the D4 full-replay GEOADD command.
func geoaddPropagateArgs(key string, opts GeoAddOptions, members []GeoMember) []byte {
	args := make([][]byte, 0, 1+3*len(members)+3)
	args = append(args, []byte("GEOADD"), []byte(key))
	if opts.NX {
		args = append(args, []byte("NX"))
	}
	if opts.XX {
		args = append(args, []byte("XX"))
	}
	if opts.CH {
		args = append(args, []byte("CH"))
	}
	for _, m := range members {
		args = append(
			args,
			[]byte(strconv.FormatFloat(
				m.Lon,
				'f',
				-1,
				64,
			)),
			[]byte(strconv.FormatFloat(
				m.Lat,
				'f',
				-1,
				64,
			)),
			[]byte(m.Member),
		)
	}
	return encodePropagateCommand(args...)
}
