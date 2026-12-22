package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/lbp0200/BoltDB/internal/proto"
	"github.com/lbp0200/BoltDB/internal/store"
)

func jsonArity(command string) proto.RESP {
	return proto.NewError(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(command)))
}

func jsonCommandError(err error) proto.RESP {
	if strings.HasPrefix(err.Error(), "Error occurred on position") {
		return proto.NewError(err.Error())
	}
	if errors.Is(err, store.ErrWrongType) {
		return proto.NewError("Existing key has wrong Redis type")
	}
	return wrapLogError(err)
}

func jsonMissingKeyError() proto.RESP {
	return proto.NewError("ERR could not perform this operation on a key that doesn't exist")
}

func jsonIntResults(results store.JSONIntResults) proto.RESP {
	if !results.JSONPath {
		if len(results.Values) == 0 || results.Values[0] == nil {
			return &proto.Null{}
		}
		return proto.NewInteger(*results.Values[0])
	}
	elems := make([]proto.RESP, len(results.Values))
	for i, value := range results.Values {
		if value == nil {
			elems[i] = &proto.Null{}
		} else {
			elems[i] = proto.NewInteger(*value)
		}
	}
	return &proto.NestedArray{Elems: elems}
}

func (h *Handler) handleJSON_SET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) == 5 && ((strings.EqualFold(string(args[3]), "NX") && strings.EqualFold(string(args[4]), "XX")) ||
		(strings.EqualFold(string(args[3]), "XX") && strings.EqualFold(string(args[4]), "NX"))) {
		return proto.NewError("ERR syntax error")
	}
	if len(args) < 3 || len(args) > 4 {
		return jsonArity("JSON.SET")
	}
	key, path, value := string(args[0]), string(args[1]), string(args[2])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	if !json.Valid([]byte(value)) {
		if strings.HasPrefix(strings.TrimSpace(value), "{") {
			return proto.NewError("key must be a string at line 1 column 2")
		}
		return proto.NewError("expected value at line 1 column 1")
	}
	nx, xx := false, false
	if len(args) == 4 {
		switch strings.ToUpper(string(args[3])) {
		case "NX":
			nx = true
		case "XX":
			xx = true
		default:
			return proto.NewError("ERR syntax error")
		}
	}
	result, wrote, err := h.Db.JSONSet(store.JSONSetOptions{Key: key, Path: path, Value: value, NX: nx, XX: xx})
	if err != nil {
		return jsonCommandError(err)
	}
	if !wrote {
		return h.nilBulkOrNull(state)
	}
	h.markDirtyKeys(state, key)
	return proto.NewSimpleString(result)
}

func (h *Handler) handleJSON_GET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return jsonArity("JSON.GET")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	paths := make([]string, 0, len(args)-1)
	for _, arg := range args[1:] {
		paths = append(paths, string(arg))
	}
	results, err := h.Db.JSONGet(key, paths...)
	if errors.Is(err, store.ErrKeyNotFound) {
		h.recordKeyspaceMiss()
		return h.nilBulkOrNull(state)
	}
	if err != nil {
		return jsonCommandError(err)
	}
	h.recordKeyspaceHit()
	if len(paths) == 0 {
		return proto.NewBulkString([]byte(results[0]))
	}
	if len(results) == 1 {
		return proto.NewBulkString([]byte(results[0]))
	}
	var builder strings.Builder
	builder.WriteByte('{')
	for i := 0; i < len(paths); i++ {
		if i > 0 {
			builder.WriteByte(',')
		}
		pathJSON, _ := json.Marshal(paths[i])
		builder.Write(pathJSON)
		builder.WriteByte(':')
		builder.WriteString(results[i])
	}
	builder.WriteByte('}')
	return proto.NewBulkString([]byte(builder.String()))
}

func (h *Handler) handleJSON_DEL(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 {
		return jsonArity("JSON.DEL")
	}
	key := string(args[0])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	paths := make([]string, 0, len(args)-1)
	for _, arg := range args[1:] {
		paths = append(paths, string(arg))
	}
	count, err := h.Db.JSONDel(key, paths...)
	if err != nil {
		return jsonCommandError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(count)
}

func (h *Handler) handleJSON_TYPE(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 || len(args) > 2 {
		return jsonArity("JSON.TYPE")
	}
	key, path := string(args[0]), "."
	if len(args) == 2 {
		path = string(args[1])
	}
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	result, err := h.Db.JSONType(key, path)
	if errors.Is(err, store.ErrKeyNotFound) {
		h.recordKeyspaceMiss()
		if state.respVersion == 3 {
			return &proto.NestedArray{Elems: []proto.RESP{&proto.Null{}}}
		}
		return h.nilBulkOrNull(state)
	}
	if err != nil {
		return jsonCommandError(err)
	}
	h.recordKeyspaceHit()
	if strings.HasPrefix(path, "$") {
		var values []string
		if err := json.Unmarshal([]byte(result), &values); err != nil {
			return wrapLogError(err)
		}
		inner := make([]proto.RESP, len(values))
		for i, value := range values {
			inner[i] = proto.NewBulkString([]byte(value))
		}
		if state.respVersion == 3 {
			return &proto.NestedArray{Elems: []proto.RESP{&proto.NestedArray{Elems: inner}}}
		}
		return &proto.NestedArray{Elems: inner}
	}
	if state.respVersion == 3 {
		return &proto.NestedArray{Elems: []proto.RESP{proto.NewBulkString([]byte(result))}}
	}
	return proto.NewBulkString([]byte(result))
}

func (h *Handler) handleJSON_MGET(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return jsonArity("JSON.MGET")
	}
	path := string(args[len(args)-1])
	keys := make([]string, 0, len(args)-1)
	for _, arg := range args[:len(args)-1] {
		keys = append(keys, string(arg))
	}
	if resp := h.checkAndHandleMultiKeyRedirect(keys); resp != nil {
		return resp
	}
	results, err := h.Db.JSONMGet(path, keys...)
	if err != nil {
		return jsonCommandError(err)
	}
	arr := make([][]byte, len(results))
	for i, result := range results {
		if result != "" {
			arr[i] = []byte(result)
		}
	}
	return &proto.Array{Args: arr}
}

func (h *Handler) handleJSON_ARRAPPEND(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 3 {
		return jsonArity("JSON.ARRAPPEND")
	}
	key, path := string(args[0]), string(args[1])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	values := make([]string, 0, len(args)-2)
	for _, arg := range args[2:] {
		value := string(arg)
		if !json.Valid([]byte(value)) {
			return proto.NewError("expected value at line 1 column 1")
		}
		values = append(values, value)
	}
	results, err := h.Db.JSONArrAppendResults(key, path, values...)
	if errors.Is(err, store.ErrKeyNotFound) {
		return jsonMissingKeyError()
	}
	if err != nil {
		return jsonCommandError(err)
	}
	h.markDirtyKeys(state, key)
	return jsonIntResults(results)
}

func (h *Handler) handleJSON_ARRLEN(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 || len(args) > 2 {
		return jsonArity("JSON.ARRLEN")
	}
	key, path := string(args[0]), "."
	if len(args) == 2 {
		path = string(args[1])
	}
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	results, err := h.Db.JSONArrLenResults(key, path)
	if errors.Is(err, store.ErrKeyNotFound) {
		h.recordKeyspaceMiss()
		return h.nilBulkOrNull(state)
	}
	if err != nil {
		return jsonCommandError(err)
	}
	h.recordKeyspaceHit()
	return jsonIntResults(results)
}

func (h *Handler) handleJSON_OBJKEYS(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 || len(args) > 2 {
		return jsonArity("JSON.OBJKEYS")
	}
	key, path := string(args[0]), "."
	if len(args) == 2 {
		path = string(args[1])
	}
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	results, err := h.Db.JSONObjKeysResults(key, path)
	if errors.Is(err, store.ErrKeyNotFound) {
		h.recordKeyspaceMiss()
		return h.nilBulkOrNull(state)
	}
	if err != nil {
		return jsonCommandError(err)
	}
	h.recordKeyspaceHit()
	if !results.JSONPath {
		if len(results.Values) == 0 {
			return h.nilBulkOrNull(state)
		}
		arr := make([][]byte, len(results.Values[0]))
		for i, value := range results.Values[0] {
			arr[i] = []byte(value)
		}
		return &proto.Array{Args: arr}
	}
	elems := make([]proto.RESP, len(results.Values))
	for i, keys := range results.Values {
		if results.Null[i] {
			elems[i] = &proto.Null{}
			continue
		}
		arr := make([][]byte, len(keys))
		for j, key := range keys {
			arr[j] = []byte(key)
		}
		elems[i] = &proto.Array{Args: arr}
	}
	return &proto.NestedArray{Elems: elems}
}

func jsonNumericArg(value string) bool {
	if value == "" {
		return false
	}
	var number json.Number
	if err := json.Unmarshal([]byte(value), &number); err != nil {
		return false
	}
	return number.String() == value
}

func (h *Handler) handleJSON_NUMINCRBY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleJSONNum(state, args, remoteAddr, false)
}

func (h *Handler) handleJSON_NUMMULTBY(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	return h.handleJSONNum(state, args, remoteAddr, true)
}

func (h *Handler) handleJSONNum(state *connState, args [][]byte, remoteAddr string, multiply bool) proto.RESP {
	command := "JSON.NUMINCRBY"
	if multiply {
		command = "JSON.NUMMULTBY"
	}
	if len(args) != 3 {
		return jsonArity(command)
	}
	key, path, operand := string(args[0]), string(args[1]), string(args[2])
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	if !jsonNumericArg(operand) {
		return proto.NewError("ERR expected ident at line 1 column 2")
	}
	result, err := h.Db.JSONNumOperate(key, path, operand, multiply)
	if errors.Is(err, store.ErrKeyNotFound) {
		return jsonMissingKeyError()
	}
	if err != nil {
		return jsonCommandError(err)
	}
	h.markDirtyKeys(state, key)
	if state.respVersion == 3 && strings.HasPrefix(path, "$") {
		var values []any
		if err := json.Unmarshal([]byte(result), &values); err != nil {
			return wrapLogError(err)
		}
		elems := make([]proto.RESP, len(values))
		for i, value := range values {
			switch typed := value.(type) {
			case nil:
				elems[i] = &proto.Null{}
			case float64:
				if typed == float64(int64(typed)) && !strings.ContainsAny(result, ".eE") {
					elems[i] = proto.NewInteger(int64(typed))
				} else {
					elems[i] = &proto.Double{Value: typed}
				}
			}
		}
		return &proto.NestedArray{Elems: elems}
	}
	return proto.NewBulkString([]byte(result))
}

func (h *Handler) handleJSON_CLEAR(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 1 || len(args) > 2 {
		return jsonArity("JSON.CLEAR")
	}
	key, path := string(args[0]), "."
	if len(args) == 2 {
		path = string(args[1])
	}
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	count, err := h.Db.JSONClear(key, path)
	if errors.Is(err, store.ErrKeyNotFound) {
		return jsonMissingKeyError()
	}
	if err != nil {
		return jsonCommandError(err)
	}
	if count > 0 {
		h.markDirtyKeys(state, key)
	}
	return proto.NewInteger(count)
}

func (h *Handler) handleJSON_DEBUG(state *connState, args [][]byte, remoteAddr string) proto.RESP {
	if len(args) < 2 {
		return jsonArity("JSON.DEBUG")
	}
	if !strings.EqualFold(string(args[0]), "MEMORY") {
		return proto.NewError("ERR unknown subcommand - try `JSON.DEBUG HELP`")
	}
	if len(args) > 3 {
		return jsonArity("JSON.DEBUG")
	}
	key, path := string(args[1]), "."
	if len(args) == 3 {
		path = string(args[2])
	}
	if resp := h.checkAndHandleRedirect(state, key); resp != nil {
		return resp
	}
	results, err := h.Db.JSONDebugMemoryResults(key, path)
	if errors.Is(err, store.ErrKeyNotFound) {
		return proto.NewInteger(0)
	}
	if err != nil {
		return jsonCommandError(err)
	}
	return jsonIntResults(results)
}
