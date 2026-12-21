package server

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

const (
	geoLatMin = -85.05112878
	geoLatMax = 85.05112878
)

// parseGeoCoord validates a longitude/latitude pair like Redis'
// extractLongLatOrReply：非数值 → value is not a valid float；
// 越界 → invalid longitude,latitude pair <lon>,<lat>（%.6f 格式）。
func parseGeoCoord(lonArg, latArg string) (float64, float64, string) {
	lon, err1 := strconv.ParseFloat(lonArg, 64)
	if err1 != nil || math.IsNaN(lon) {
		return 0, 0, "ERR value is not a valid float"
	}
	lat, err2 := strconv.ParseFloat(latArg, 64)
	if err2 != nil || math.IsNaN(lat) {
		return 0, 0, "ERR value is not a valid float"
	}
	if lon < -180 || lon > 180 || lat < geoLatMin || lat > geoLatMax {
		return 0, 0, fmt.Sprintf(
			"ERR invalid longitude,latitude pair %.6f,%.6f",
			lon,
			lat,
		)
	}
	return lon, lat, ""
}

// parseGeoBoxDimension validates a BYBOX width/height (GEO-15：负值使用
// Redis 的 height or width cannot be negative 文案)。
func parseGeoBoxDimension(arg string) (float64, string) {
	v, err := strconv.ParseFloat(arg, 64)
	if err != nil || math.IsNaN(v) {
		return 0, "ERR need numeric radius"
	}
	if v < 0 {
		return 0, "ERR height or width cannot be negative"
	}
	return v, ""
}

// parseGeoDistance validates a non-negative distance/width/height value
// (Redis rejects NaN and negative values).
func parseGeoDistance(arg string) (float64, string) {
	v, err := strconv.ParseFloat(arg, 64)
	if err != nil || math.IsNaN(v) {
		return 0, "ERR need numeric radius"
	}
	if v < 0 {
		return 0, "ERR radius cannot be negative"
	}
	return v, ""
}

// normalizeGeoUnit validates the distance unit (Redis: M, KM, FT, MI).
func normalizeGeoUnit(unit string) (string, bool) {
	switch strings.ToUpper(unit) {
	case "M", "KM", "FT", "MI":
		return strings.ToLower(unit), true
	}
	return "", false
}

// geoArityError 返回 Redis 8 风格的小写命令名 arity 错误文案。
func geoArityError(cmd string) proto.RESP {
	return proto.NewError("ERR wrong number of arguments for '" + cmd + "' command")
}

// handleGEOADD 实现 GEOADD 命令
func (h *Handler) handleGEOADD(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		return geoArityError("geoadd")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	var opts store.GeoAddOptions
	members := make([]store.GeoMember, 0)

	// Parse options: NX XX CH (before the lon/lat/member triples)
	i := 1
parseOpts:
	for i < len(args)-2 {
		switch strings.ToUpper(string(args[i])) {
		case "NX":
			opts.NX = true
			i++
		case "XX":
			opts.XX = true
			i++
		case "CH":
			opts.CH = true
			i++
		default:
			break parseOpts
		}
	}
	if opts.NX && opts.XX {
		return proto.NewError("ERR syntax error")
	}
	// 尾随参数必须是 3 的倍数（GEO-09：Redis 对剩余非整三元组报 syntax error）
	if (len(args)-i)%3 != 0 || len(args)-i < 3 {
		return proto.NewError("ERR syntax error")
	}

	for ; i+2 < len(args); i += 3 {
		lon, lat, coordErr := parseGeoCoord(string(args[i]), string(args[i+1]))
		if coordErr != "" {
			return proto.NewError(coordErr)
		}
		members = append(members, store.GeoMember{
			Lat:    lat,
			Lon:    lon,
			Member: string(args[i+2]),
		})
	}
	added, err := h.Db.GeoAddWithOptions(key, opts, members)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if added > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(added)
}

// handleGEOPOS 实现 GEOPOS 命令
func (h *Handler) handleGEOPOS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return geoArityError("geopos")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = string(args[i])
	}
	positions, err := h.Db.GeoPos(key, members...)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	for _, pos := range positions {
		if pos[0] == 0 && pos[1] == 0 {
			h.recordKeyspaceMiss()
		} else {
			h.recordKeyspaceHit()
		}
	}
	results := make([]proto.RESP, len(positions))
	for i, pos := range positions {
		if pos[0] == 0 && pos[1] == 0 {
			// Redis：缺失成员 RESP2 回空数组（GEO-07），RESP3 回 Null
			if state.respVersion == 3 {
				results[i] = &proto.Null{}
			} else {
				results[i] = &proto.NestedArray{Elems: []proto.RESP{}}
			}
		} else if state.respVersion == 3 {
			// RESP3 坐标为 Double 类型（GEO-08）
			results[i] = &proto.NestedArray{
				Elems: []proto.RESP{
					&proto.Double{Value: pos[1]},
					&proto.Double{Value: pos[0]},
				},
			}
		} else {
			results[i] = &proto.NestedArray{
				Elems: []proto.RESP{
					proto.NewBulkString([]byte(proto.FormatRedisDouble(pos[1]))),
					proto.NewBulkString([]byte(proto.FormatRedisDouble(pos[0]))),
				},
			}
		}
	}
	return &proto.NestedArray{Elems: results}
}

// handleGEOHASH 实现 GEOHASH 命令
func (h *Handler) handleGEOHASH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return geoArityError("geohash")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = string(args[i])
	}
	hashes, err := h.Db.GeoHash(key, members...)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	for _, hv := range hashes {
		if hv == "" {
			h.recordKeyspaceMiss()
		} else {
			h.recordKeyspaceHit()
		}
	}
	hasMissing := slices.Contains(hashes, "")
	if hasMissing && state.respVersion == 3 {
		elems := make([]proto.RESP, len(hashes))
		for i, hv := range hashes {
			if hv == "" {
				elems[i] = &proto.Null{}
			} else {
				elems[i] = proto.NewBulkString([]byte(hv))
			}
		}
		return &proto.NestedArray{Elems: elems}
	}
	hashResults := make([][]byte, len(hashes))
	for i, hv := range hashes {
		if hv == "" {
			hashResults[i] = nil
		} else {
			hashResults[i] = []byte(hv)
		}
	}
	return &proto.Array{Args: hashResults}
}

// handleGEODIST 实现 GEODIST 命令
func (h *Handler) handleGEODIST(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 || len(args) > 4 {
		return geoArityError("geodist")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	member1 := string(args[1])
	member2 := string(args[2])
	unit := "m"
	if len(args) >= 4 {
		var unitOK bool
		unit, unitOK = normalizeGeoUnit(string(args[3]))
		if !unitOK {
			return proto.NewError("ERR unsupported unit provided. please use M, KM, FT, MI")
		}
	}
	dist, found, err := h.Db.GeoDist(
		key,
		member1,
		member2,
		unit,
	)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if !found {
		// 缺失键/成员 → nil（Redis 语义，GEO-06）
		h.recordKeyspaceMiss()
		return nilBulkString(state.respVersion)
	}
	h.recordKeyspaceHit()
	return proto.NewBulkString([]byte(fmt.Sprintf("%.4f", dist)))
}

// handleGEORADIUS 实现 GEORADIUS 命令
func (h *Handler) handleGEORADIUS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 5 {
		return geoArityError("georadius")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	lon, lat, coordErr := parseGeoCoord(string(args[1]), string(args[2]))
	if coordErr != "" {
		return proto.NewError(coordErr)
	}
	radius, distErr := parseGeoDistance(string(args[3]))
	if distErr != "" {
		return proto.NewError(distErr)
	}
	unit, unitOK := normalizeGeoUnit(string(args[4]))
	if !unitOK {
		return proto.NewError("ERR unsupported unit provided. please use M, KM, FT, MI")
	}
	return h.geoRadiusCommon(geoRadiusCommonOptions{
		State:  state,
		Key:    key,
		Lon:    lon,
		Lat:    lat,
		Radius: radius,
		Unit:   unit,
		Opts:   args[5:],
	})
}

// handleGEORADIUSBYMEMBER 实现 GEORADIUSBYMEMBER 命令：以成员坐标为圆心搜索。
func (h *Handler) handleGEORADIUSBYMEMBER(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 4 {
		return geoArityError("georadiusbymember")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	positions, err := h.Db.GeoPos(key, string(args[1]))
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(positions) == 0 || (positions[0][0] == 0 && positions[0][1] == 0) {
		return proto.NewError("ERR could not decode requested zset member")
	}
	radius, distErr := parseGeoDistance(string(args[2]))
	if distErr != "" {
		return proto.NewError(distErr)
	}
	unit, unitOK := normalizeGeoUnit(string(args[3]))
	if !unitOK {
		return proto.NewError("ERR unsupported unit provided. please use M, KM, FT, MI")
	}
	return h.geoRadiusCommon(geoRadiusCommonOptions{
		State:  state,
		Key:    key,
		Lon:    positions[0][1],
		Lat:    positions[0][0],
		Radius: radius,
		Unit:   unit,
		Opts:   args[4:],
	})
}

// hasGeoRadiusStoreOpt 报告选项里是否含 STORE/STOREDIST（_RO 变体禁止）。
func hasGeoRadiusStoreOpt(opts [][]byte) bool {
	for _, o := range opts {
		switch strings.ToUpper(string(o)) {
		case "STORE", "STOREDIST":
			return true
		}
	}
	return false
}

// handleGEORADIUS_RO 实现 GEORADIUS_RO 命令（只读变体，禁止 STORE）。
func (h *Handler) handleGEORADIUS_RO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) >= 6 && hasGeoRadiusStoreOpt(args[5:]) {
		return proto.NewError("ERR syntax error")
	}
	return h.handleGEORADIUS(state, args, remoteAddr)
}

// handleGEORADIUSBYMEMBER_RO 实现 GEORADIUSBYMEMBER_RO 命令（只读变体，禁止 STORE）。
func (h *Handler) handleGEORADIUSBYMEMBER_RO(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) > 4 && hasGeoRadiusStoreOpt(args[4:]) {
		return proto.NewError("ERR syntax error")
	}
	return h.handleGEORADIUSBYMEMBER(state, args, remoteAddr)
}

// geoRadiusCommonOptions holds parameters for geoRadiusCommon.
type geoRadiusCommonOptions struct {
	State  *connState
	Key    string
	Lon    float64
	Lat    float64
	Radius float64
	Unit   string
	Opts   [][]byte
}

type geoRadiusOptions struct {
	count     int
	withDist  bool
	withHash  bool
	withCoord bool
	storeKey  string
	storeDist bool
	asc       bool
	desc      bool
	any       bool
}

// parseGeoRadiusOptions parses GEORADIUS/GEORADIUSBYMEMBER trailing options.
func parseGeoRadiusOptions(opts [][]byte) (geoRadiusOptions, proto.RESP) {
	var out geoRadiusOptions
	var countGiven bool
	i := 0
	for i < len(opts) {
		opt := strings.ToUpper(string(opts[i]))
		switch opt {
		case "WITHCOORD":
			out.withCoord = true
			i++
		case "WITHDIST":
			out.withDist = true
			i++
		case "WITHHASH":
			out.withHash = true
			i++
		case "COUNT":
			if i+1 >= len(opts) {
				return out, proto.NewError("ERR syntax error")
			}
			c, err := strconv.Atoi(string(opts[i+1]))
			if err != nil {
				return out, proto.NewError("ERR value is not an integer or out of range")
			}
			if c < 1 {
				return out, proto.NewError("ERR COUNT must be > 0")
			}
			out.count = c
			countGiven = true
			i += 2
		case "ANY":
			if !countGiven {
				return out, proto.NewError("ERR syntax error")
			}
			out.any = true
			i++
		case "ASC":
			out.asc = true
			i++
		case "DESC":
			out.desc = true
			i++
		case "STORE":
			if i+1 >= len(opts) {
				return out, proto.NewError("ERR syntax error")
			}
			out.storeKey = string(opts[i+1])
			out.storeDist = false
			i += 2
		case "STOREDIST":
			if i+1 >= len(opts) {
				return out, proto.NewError("ERR syntax error")
			}
			out.storeKey = string(opts[i+1])
			out.storeDist = true
			i += 2
		default:
			return out, proto.NewError("ERR syntax error")
		}
	}
	return out, nil
}

// geoRadiusStoreSearch handles the STORE/STOREDIST variant of GEORADIUS.
func (h *Handler) geoRadiusStoreSearch(
	state *connState,
	key string,
	lon,
	lat,
	radius float64,
	unit string,
	parsed geoRadiusOptions,
) proto.RESP {
	// STORE/STOREDIST 路径：结果写入 zset，返回写入数量（Redis 语义）。
	h.markDirtyKeys(state, parsed.storeKey)
	added, err := h.Db.GeoSearchStore(store.GeoSearchStoreOptions{
		DstKey:    parsed.storeKey,
		SrcKey:    key,
		CenterLon: lon,
		CenterLat: lat,
		Radius:    radius,
		Unit:      unit,
		Count:     parsed.count,
		Any:       parsed.any,
		Asc:       parsed.asc,
		Desc:      parsed.desc,
		StoreDist: parsed.storeDist,
		Shape:     "RADIUS",
		BoxHeight: 0,
	})
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	// GEORADIUS 是只读标志命令，通用传播不触发；这里按规范化命令
	// （GEORADIUS key lon lat radius unit [COUNT n] STORE|STOREDIST dst）
	// 显式传播，保证 replica 与 master 的 zset 结果一致。
	if h.Replication != nil && h.Replication.IsMaster() {
		propArgs := [][]byte{[]byte("GEORADIUS"), []byte(key),
			[]byte(strconv.FormatFloat(
				lon,
				'f',
				-1,
				64,
			)),
			[]byte(strconv.FormatFloat(
				lat,
				'f',
				-1,
				64,
			)),
			[]byte(strconv.FormatFloat(
				radius,
				'f',
				-1,
				64,
			)),
			[]byte(unit)}
		if parsed.count > 0 {
			propArgs = append(propArgs, []byte("COUNT"), []byte(strconv.Itoa(parsed.count)))
		}
		if parsed.storeDist {
			propArgs = append(propArgs, []byte("STOREDIST"), []byte(parsed.storeKey))
		} else {
			propArgs = append(propArgs, []byte("STORE"), []byte(parsed.storeKey))
		}
		h.Replication.PropagateCommand(propArgs)
	}
	return proto.NewInteger(added)
}

// geoRadiusSearch runs the read-only GEORADIUS query and formats its reply.
func (h *Handler) geoRadiusSearch(
	state *connState,
	key string,
	lon,
	lat,
	radius float64,
	unit string,
	parsed geoRadiusOptions,
) proto.RESP {
	results, err := h.Db.GeoRadius(store.GeoRadiusOptions{
		Key:       key,
		Lon:       lon,
		Lat:       lat,
		Radius:    radius,
		Unit:      unit,
		Count:     parsed.count,
		Any:       parsed.any,
		Asc:       parsed.asc,
		Desc:      parsed.desc,
		WithDist:  parsed.withDist,
		WithHash:  parsed.withHash,
		WithCoord: parsed.withCoord,
	})
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapLogError(err)
	}
	if len(results) == 0 {
		if exists, err := h.Db.Exists(key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	if !parsed.withCoord && !parsed.withDist && !parsed.withHash {
		resp := make([][]byte, len(results))
		for i, r := range results {
			resp[i] = []byte(r.Member)
		}
		return &proto.Array{Args: resp}
	}
	resp := make([]proto.RESP, len(results))
	for i, r := range results {
		elems := []proto.RESP{proto.NewBulkString([]byte(r.Member))}
		if parsed.withDist {
			elems = append(elems, proto.NewBulkString([]byte(fmt.Sprintf("%.4f", r.Dist))))
		}
		if parsed.withHash {
			elems = append(elems, proto.NewInteger(int64(r.HashBits)))
		}
		if parsed.withCoord {
			elems = append(elems, geoCoordPair(state, r.Lon, r.Lat))
		}
		resp[i] = &proto.NestedArray{Elems: elems}
	}
	return &proto.NestedArray{Elems: resp}
}

// geoCoordPair 返回 [lon, lat] 坐标对：RESP3 用 Double（Redis 语义），
// RESP2 用 bulk string。
func geoCoordPair(state *connState, lon, lat float64) *proto.NestedArray {
	if state.respVersion == 3 {
		return &proto.NestedArray{
			Elems: []proto.RESP{
				&proto.Double{Value: lon},
				&proto.Double{Value: lat},
			},
		}
	}
	return &proto.NestedArray{
		Elems: []proto.RESP{
			proto.NewBulkString([]byte(proto.FormatRedisDouble(lon))),
			proto.NewBulkString([]byte(proto.FormatRedisDouble(lat))),
		},
	}
}

func (h *Handler) geoRadiusCommon(options geoRadiusCommonOptions) proto.RESP {
	state := options.State
	key := options.Key
	lon := options.Lon
	lat := options.Lat
	radius := options.Radius
	unit := options.Unit
	parsed, errResp := parseGeoRadiusOptions(options.Opts)
	if errResp != nil {
		return errResp
	}
	if parsed.storeKey != "" {
		if resp := h.checkAndHandleMultiKeyRedirect([]string{key, parsed.storeKey}); resp != nil {
			return resp
		}
		return h.geoRadiusStoreSearch(
			state,
			key,
			lon,
			lat,
			radius,
			unit,
			parsed,
		)
	}
	return h.geoRadiusSearch(
		state,
		key,
		lon,
		lat,
		radius,
		unit,
		parsed,
	)
}

type geoSearchArgs struct {
	key                                     string
	centerLon, centerLat, radius, boxHeight float64
	unit                                    string
	count                                   int
	withDist, withHash, withCoord           bool
	searchByBox, zeroBox                    bool
	asc, desc, any                          bool
}

// parseGeoSearchArgs parses GEOSEARCH query and options.
func (h *Handler) parseGeoSearchArgs(args [][]byte) (geoSearchArgs, proto.RESP) {
	out := geoSearchArgs{key: string(args[0])}
	var countGiven bool
	i := 1
	if strings.EqualFold(string(args[i]), "FROMMEMBER") {
		if i+1 >= len(args) {
			return out, proto.NewError("ERR syntax error")
		}
		member := string(args[i+1])
		positions, err := h.Db.GeoPos(out.key, member)
		if err != nil || len(positions) == 0 || (positions[0][0] == 0 && positions[0][1] == 0) {
			return out, proto.NewError("ERR could not decode requested zset member")
		}
		out.centerLon = positions[0][1]
		out.centerLat = positions[0][0]
		i += 2
	} else if strings.EqualFold(string(args[i]), "FROMLONLAT") {
		if i+2 >= len(args) {
			return out, proto.NewError("ERR syntax error")
		}
		var coordErr string
		out.centerLon, out.centerLat, coordErr = parseGeoCoord(string(args[i+1]), string(args[i+2]))
		if coordErr != "" {
			return out, proto.NewError(coordErr)
		}
		i += 3
	} else {
		return out, proto.NewError("ERR syntax error")
	}

	if i >= len(args) {
		return out, proto.NewError("ERR syntax error")
	}
	if strings.EqualFold(string(args[i]), "BYRADIUS") {
		if i+2 >= len(args) {
			return out, proto.NewError("ERR syntax error")
		}
		var distErr string
		out.radius, distErr = parseGeoDistance(string(args[i+1]))
		if distErr != "" {
			return out, proto.NewError(distErr)
		}
		var unitOK bool
		out.unit, unitOK = normalizeGeoUnit(string(args[i+2]))
		if !unitOK {
			return out, proto.NewError("ERR unsupported unit provided. please use M, KM, FT, MI")
		}
		i += 3
	} else if strings.EqualFold(string(args[i]), "BYBOX") {
		if i+3 >= len(args) {
			return out, proto.NewError("ERR syntax error")
		}
		width, wErr := parseGeoBoxDimension(string(args[i+1]))
		if wErr != "" {
			return out, proto.NewError(wErr)
		}
		height, hErr := parseGeoBoxDimension(string(args[i+2]))
		if hErr != "" {
			return out, proto.NewError(hErr)
		}
		var unitOK bool
		out.unit, unitOK = normalizeGeoUnit(string(args[i+3]))
		if !unitOK {
			return out, proto.NewError("ERR unsupported unit provided. please use M, KM, FT, MI")
		}
		// Redis accepts 0 width/height for BYBOX (empty result).
		if width == 0 || height == 0 {
			out.zeroBox = true
			return out, nil
		}
		out.radius = width
		out.boxHeight = height
		out.searchByBox = true
		i += 4
	} else {
		return out, proto.NewError("ERR syntax error")
	}

	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "ASC":
			out.asc = true
			i++
		case "DESC":
			out.desc = true
			i++
		case "COUNT":
			if i+1 >= len(args) {
				return out, proto.NewError("ERR syntax error")
			}
			c, err := strconv.Atoi(string(args[i+1]))
			if err != nil {
				return out, proto.NewError("ERR value is not an integer or out of range")
			}
			if c < 1 {
				return out, proto.NewError("ERR COUNT must be > 0")
			}
			out.count = c
			countGiven = true
			i += 2
		case "ANY":
			if !countGiven {
				return out, proto.NewError("ERR syntax error")
			}
			out.any = true
			i++
		case "WITHCOORD":
			out.withCoord = true
			i++
		case "WITHDIST":
			out.withDist = true
			i++
		case "WITHHASH":
			out.withHash = true
			i++
		default:
			return out, proto.NewError("ERR syntax error")
		}
	}
	return out, nil
}

// execGeoSearch runs the GEOSEARCH query and formats its reply.
func (h *Handler) execGeoSearch(state *connState, query geoSearchArgs) proto.RESP {
	var results []store.GeoSearchResult
	var err error
	if query.searchByBox {
		results, err = h.Db.GeoSearchBox(store.GeoSearchBoxOptions{
			Key:       query.key,
			CenterLon: query.centerLon,
			CenterLat: query.centerLat,
			Width:     query.radius,
			Height:    query.boxHeight,
			Unit:      query.unit,
			Count:     query.count,
			Any:       query.any,
			Asc:       query.asc,
			Desc:      query.desc,
			WithDist:  query.withDist,
			WithHash:  query.withHash,
			WithCoord: query.withCoord,
		})
	} else {
		results, err = h.Db.GeoSearch(store.GeoSearchOptions{
			Key:       query.key,
			CenterLon: query.centerLon,
			CenterLat: query.centerLat,
			Radius:    query.radius,
			Unit:      query.unit,
			Count:     query.count,
			Any:       query.any,
			Asc:       query.asc,
			Desc:      query.desc,
			WithDist:  query.withDist,
			WithHash:  query.withHash,
			WithCoord: query.withCoord,
		})
	}
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapStoreError(err)
	}
	if len(results) == 0 {
		if exists, err := h.Db.Exists(query.key); err == nil && !exists {
			h.recordKeyspaceMiss()
		} else if err == nil && exists {
			h.recordKeyspaceHit()
		}
	} else {
		h.recordKeyspaceHit()
	}
	if !query.withCoord && !query.withDist && !query.withHash {
		resp := make([][]byte, len(results))
		for i, r := range results {
			resp[i] = []byte(r.Member)
		}
		return &proto.Array{Args: resp}
	}
	resp := make([]proto.RESP, len(results))
	for i, r := range results {
		elems := []proto.RESP{proto.NewBulkString([]byte(r.Member))}
		if query.withDist {
			elems = append(elems, proto.NewBulkString([]byte(fmt.Sprintf("%.4f", r.Dist))))
		}
		if query.withHash {
			elems = append(elems, proto.NewInteger(int64(r.HashBits)))
		}
		if query.withCoord {
			elems = append(elems, geoCoordPair(state, r.Lon, r.Lat))
		}
		resp[i] = &proto.NestedArray{Elems: elems}
	}
	return &proto.NestedArray{Elems: resp}
}

// handleGEOSEARCH 实现 GEOSEARCH 命令
func (h *Handler) handleGEOSEARCH(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// Redis 最小形态：key FROMMEMBER m BYRADIUS r unit（args >= 6）
	if len(args) < 6 {
		return geoArityError("geosearch")
	}
	if resp := h.checkAndHandleRedirect(state, string(args[0])); resp != nil {
		return resp
	}
	query, errResp := h.parseGeoSearchArgs(args)
	if errResp != nil {
		return errResp
	}
	if query.zeroBox {
		return &proto.Array{Args: [][]byte{}}
	}
	return h.execGeoSearch(state, query)
}

// handleGEOSEARCHSTORE 实现 GEOSEARCHSTORE 命令
func (h *Handler) handleGEOSEARCHSTORE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	// Redis 最小形态：dst src FROMMEMBER m BYRADIUS r unit（args >= 7）
	if len(args) < 7 {
		return geoArityError("geosearchstore")
	}
	dstKey := string(args[0])
	srcKey := string(args[1])
	if resp := h.checkAndHandleMultiKeyRedirect([]string{dstKey, srcKey}); resp != nil {
		return resp
	}

	var centerLon, centerLat float64
	var radius, boxHeight float64
	var unit string
	var count int
	var countGiven bool
	var storeDist bool
	var asc, desc, any bool
	searchByBox := false

	i := 2
	if i < len(args) && strings.EqualFold(string(args[i]), "FROMMEMBER") {
		if i+1 >= len(args) {
			return proto.NewError("ERR syntax error")
		}
		member := string(args[i+1])
		positions, err := h.Db.GeoPos(srcKey, member)
		if err != nil || len(positions) == 0 || (positions[0][0] == 0 && positions[0][1] == 0) {
			return proto.NewError("ERR could not decode requested zset member")
		}
		centerLon = positions[0][1]
		centerLat = positions[0][0]
		i += 2
	} else if i < len(args) && strings.EqualFold(string(args[i]), "FROMLONLAT") {
		if i+2 >= len(args) {
			return proto.NewError("ERR syntax error")
		}
		var coordErr string
		centerLon, centerLat, coordErr = parseGeoCoord(string(args[i+1]), string(args[i+2]))
		if coordErr != "" {
			return proto.NewError(coordErr)
		}
		i += 3
	}

	if i >= len(args) {
		return proto.NewError("ERR syntax error")
	}
	if strings.EqualFold(string(args[i]), "BYRADIUS") {
		if i+2 >= len(args) {
			return proto.NewError("ERR syntax error")
		}
		var distErr string
		radius, distErr = parseGeoDistance(string(args[i+1]))
		if distErr != "" {
			return proto.NewError(distErr)
		}
		var unitOK bool
		unit, unitOK = normalizeGeoUnit(string(args[i+2]))
		if !unitOK {
			return proto.NewError("ERR unsupported unit provided. please use M, KM, FT, MI")
		}
		i += 3
	} else if strings.EqualFold(string(args[i]), "BYBOX") {
		if i+3 >= len(args) {
			return proto.NewError("ERR syntax error")
		}
		width, wErr := parseGeoBoxDimension(string(args[i+1]))
		if wErr != "" {
			return proto.NewError(wErr)
		}
		height, hErr := parseGeoBoxDimension(string(args[i+2]))
		if hErr != "" {
			return proto.NewError(hErr)
		}
		var unitOK bool
		unit, unitOK = normalizeGeoUnit(string(args[i+3]))
		if !unitOK {
			return proto.NewError("ERR unsupported unit provided. please use M, KM, FT, MI")
		}
		// Redis accepts 0 width/height for BYBOX (empty result).
		if width == 0 || height == 0 {
			return proto.NewInteger(0)
		}
		radius = width
		boxHeight = height
		searchByBox = true
		i += 4
	} else {
		return proto.NewError("ERR syntax error")
	}

	for i < len(args) {
		opt := strings.ToUpper(string(args[i]))
		switch opt {
		case "ASC":
			asc = true
			desc = false
			i++
		case "DESC":
			desc = true
			asc = false
			i++
		case "COUNT":
			if i+1 >= len(args) {
				return proto.NewError("ERR syntax error")
			}
			c, err := strconv.Atoi(string(args[i+1]))
			if err != nil {
				return proto.NewError("ERR value is not an integer or out of range")
			}
			if c < 1 {
				return proto.NewError("ERR COUNT must be > 0")
			}
			count = c
			countGiven = true
			i += 2
		case "ANY":
			if !countGiven {
				return proto.NewError("ERR syntax error")
			}
			any = true
			i++
		case "WITHCOORD", "WITHDIST", "WITHHASH":
			// GEO-17：Redis 专用文案
			return proto.NewError(
				"ERR GEOSEARCHSTORE is not compatible with WITHDIST, WITHHASH and WITHCOORD options")
		case "STOREDIST":
			storeDist = true
			i++
		default:
			return proto.NewError("ERR syntax error")
		}
	}

	h.markDirtyKeys(state, dstKey)
	shape := "RADIUS"
	if searchByBox {
		shape = "BOX"
	}
	stored, err := h.Db.GeoSearchStore(store.GeoSearchStoreOptions{
		DstKey:    dstKey,
		SrcKey:    srcKey,
		CenterLon: centerLon,
		CenterLat: centerLat,
		Radius:    radius,
		Unit:      unit,
		Count:     count,
		Any:       any,
		Asc:       asc,
		Desc:      desc,
		StoreDist: storeDist,
		Shape:     shape,
		BoxHeight: boxHeight,
	})
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return proto.NewError("WRONGTYPE Operation against a key holding the wrong kind of value")
		}
		return wrapStoreError(err)
	}
	return proto.NewInteger(stored)
}
