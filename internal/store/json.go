package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strconv"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

// JSONValue represents a JSON value stored in the database.
type JSONValue struct{ Data any }

// JSONPathResult represents the result of a JSONPath query.
type JSONPathResult struct {
	Path  string
	Value any
}

type JSONSetOptions struct {
	Key   string
	Path  string
	Value string
	NX    bool
	XX    bool
}

type jsonPathToken struct {
	kind     byte
	field    string
	index    int
	wildcard bool
}

type jsonParsedPath struct {
	raw      string
	jsonPath bool
	tokens   []jsonPathToken
}

type jsonMatch struct {
	parent any
	field  string
	index  int
	value  any
}

// JSONIntResults is the result shape shared by ARRAPPEND and ARRLEN.
type JSONIntResults struct {
	JSONPath bool
	Values   []*int64
}

// JSONKeysResults is the result shape for OBJKEYS. Nil values represent Null.
type JSONKeysResults struct {
	JSONPath bool
	Values   [][]string
	Null     []bool
}

func (s *BotreonStore) jsonKey(key string) string { return prefixKeyJSONStr + key }

func jsonDecode(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if decoder.More() {
		return nil, errors.New("multiple JSON values")
	}
	return value, nil
}

func jsonParsePath(path string) (jsonParsedPath, error) {
	parsed := jsonParsedPath{raw: path}
	rest := path
	switch {
	case path == "" || path == ".":
		return parsed, nil
	case path == "$":
		parsed.jsonPath = true
		return parsed, nil
	case strings.HasPrefix(path, "$"):
		parsed.jsonPath = true
		rest = path[1:]
	case strings.HasPrefix(path, "."):
		rest = path
	default:
		rest = "." + path
	}
	for i := 0; i < len(rest); {
		switch rest[i] {
		case '.':
			i++
			start := i
			for i < len(rest) && rest[i] != '.' && rest[i] != '[' {
				i++
			}
			if start == i {
				return parsed, fmt.Errorf("ERR invalid path: %s", path)
			}
			field := rest[start:i]
			parsed.tokens = append(parsed.tokens, jsonPathToken{kind: 'f', field: field, wildcard: field == "*"})
		case '[':
			end := strings.IndexByte(rest[i:], ']')
			if end < 0 {
				return parsed, fmt.Errorf("Error occurred on position %d, \"%s <<<<----\", expected one of the following: '<string>[,<string>,...]', '<number>', ['start:end:steps'], '*'.", i+2, path)
			}
			token := rest[i+1 : i+end]
			if token == "*" {
				parsed.tokens = append(parsed.tokens, jsonPathToken{kind: 'i', wildcard: true})
			} else {
				index, err := strconv.Atoi(token)
				if err != nil {
					return parsed, fmt.Errorf("ERR invalid array index: %s", token)
				}
				parsed.tokens = append(parsed.tokens, jsonPathToken{kind: 'i', index: index})
			}
			i += end + 1
		default:
			return parsed, fmt.Errorf("ERR invalid path: %s", path)
		}
	}
	return parsed, nil
}

func jsonFind(root any, parsed jsonParsedPath) []jsonMatch {
	matches := []jsonMatch{{index: -1, value: root}}
	for _, token := range parsed.tokens {
		next := []jsonMatch{}
		for _, match := range matches {
			switch token.kind {
			case 'f':
				object, ok := match.value.(map[string]any)
				if !ok {
					continue
				}
				if token.wildcard {
					keys := make([]string, 0, len(object))
					for key := range object {
						keys = append(keys, key)
					}
					sort.Strings(keys)
					for _, key := range keys {
						next = append(next, jsonMatch{parent: object, field: key, index: -1, value: object[key]})
					}
					continue
				}
				value, exists := object[token.field]
				if exists {
					next = append(next, jsonMatch{parent: object, field: token.field, index: -1, value: value})
				}
			case 'i':
				array, ok := match.value.([]any)
				if !ok {
					continue
				}
				if token.wildcard {
					for index, value := range array {
						next = append(next, jsonMatch{parent: array, index: index, value: value})
					}
					continue
				}
				index := token.index
				if index < 0 {
					index += len(array)
				}
				if index >= 0 && index < len(array) {
					next = append(next, jsonMatch{parent: array, index: index, value: array[index]})
				}
			}
		}
		matches = next
	}
	return matches
}

func jsonLookup(root any, path string) ([]jsonMatch, jsonParsedPath, error) {
	parsed, err := jsonParsePath(path)
	if err != nil {
		return nil, parsed, err
	}
	matches := jsonFind(root, parsed)
	if !parsed.jsonPath && len(matches) == 0 {
		normalized := path
		if strings.HasPrefix(path, ".") {
			normalized = "$" + path
		} else if !strings.HasPrefix(path, "$") {
			normalized = "$." + path
		}
		return nil, parsed, fmt.Errorf("ERR Path '%s' does not exist", normalized)
	}
	return matches, parsed, nil
}

func (s *BotreonStore) jsonReadInTxn(txn *badger.Txn, key string) (any, error) {
	if err := checkKeyType(txn, key, KeyTypeJSON); err != nil {
		return nil, err
	}
	item, err := txn.Get([]byte(s.jsonKey(key)))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, ErrKeyNotFound
	}
	if err != nil {
		return nil, err
	}
	data, err := item.ValueCopy(nil)
	if err != nil {
		return nil, err
	}
	return jsonDecode(data)
}

func (s *BotreonStore) jsonWriteInTxn(txn *badger.Txn, key string, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return setEntryPreserveTTL(txn, []byte(s.jsonKey(key)), data)
}

func (s *BotreonStore) jsonView(key string, fn func(any) error) error {
	return s.db.View(func(txn *badger.Txn) error {
		root, err := s.jsonReadInTxn(txn, key)
		if err != nil {
			return err
		}
		return fn(root)
	})
}

func (s *BotreonStore) jsonUpdate(key string, command []byte, fn func(*any) error) error {
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	return s.retryUpdate(func(txn *badger.Txn) error {
		root, err := s.jsonReadInTxn(txn, key)
		if err != nil {
			return err
		}
		if err := fn(&root); err != nil {
			return err
		}
		return s.jsonWriteInTxn(txn, key, root)
	}, 30, command)
}

func jsonTypeOf(value any) string {
	switch typed := value.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case string:
		return "string"
	case json.Number:
		if strings.ContainsAny(typed.String(), ".eE") {
			return "number"
		}
		return "integer"
	case float64, float32:
		return "number"
	case int, int64:
		return "unknown"
	case []any:
		return "array"
	case map[string]any:
		return "object"
	default:
		return "unknown"
	}
}

func (s *BotreonStore) JSONSet(opts JSONSetOptions) (string, bool, error) {
	value, err := jsonDecode([]byte(opts.Value))
	if err != nil {
		return "", false, errors.New("ERR invalid JSON")
	}
	wrote := false
	s.keyLockMgr.Lock(opts.Key)
	defer s.keyLockMgr.Unlock(opts.Key)
	err = s.retryUpdate(func(txn *badger.Txn) error {
		wrote = false
		existingType := ""
		item, typeErr := txn.Get(TypeOfKeyGet(opts.Key))
		if typeErr == nil {
			data, valueErr := item.ValueCopy(nil)
			if valueErr != nil {
				return valueErr
			}
			existingType = string(data)
			if existingType != KeyTypeJSON {
				return ErrWrongType
			}
		} else if !errors.Is(typeErr, badger.ErrKeyNotFound) {
			return typeErr
		}
		exists := existingType == KeyTypeJSON
		if (opts.NX && exists) || (opts.XX && !exists) || (opts.NX && opts.XX) {
			return nil
		}
		if opts.Path == "$" || opts.Path == "." || opts.Path == "" {
			if err := txn.Set(TypeOfKeyGet(opts.Key), []byte(KeyTypeJSON)); err != nil {
				return err
			}
			if err := s.jsonWriteInTxn(txn, opts.Key, value); err != nil {
				return err
			}
			wrote = true
			return nil
		}
		if !exists {
			return nil
		}
		root, readErr := s.jsonReadInTxn(txn, opts.Key)
		if readErr != nil {
			return readErr
		}
		matches, _, pathErr := jsonLookup(root, opts.Path)
		if pathErr != nil || len(matches) == 0 {
			return pathErr
		}
		for _, match := range matches {
			switch parent := match.parent.(type) {
			case map[string]any:
				parent[match.field] = value
			case []any:
				parent[match.index] = value
			}
		}
		if err := s.jsonWriteInTxn(txn, opts.Key, root); err != nil {
			return err
		}
		wrote = true
		return nil
	}, 30, func() []byte {
		args := [][]byte{[]byte("JSON.SET"), []byte(opts.Key), []byte(opts.Path), []byte(opts.Value)}
		if opts.NX {
			args = append(args, []byte("NX"))
		}
		if opts.XX {
			args = append(args, []byte("XX"))
		}
		return encodePropagateCommand(args...)
	}())
	if err != nil {
		return "", false, err
	}
	if !wrote {
		return "", false, nil
	}
	return "OK", true, nil
}

func (s *BotreonStore) JSONGet(key string, paths ...string) ([]string, error) {
	if len(paths) == 0 {
		paths = []string{"."}
	}
	results := make([]string, len(paths))
	err := s.jsonView(key, func(root any) error {
		for i, path := range paths {
			matches, parsed, err := jsonLookup(root, path)
			if err != nil {
				return err
			}
			var value any
			if parsed.jsonPath {
				value = make([]any, len(matches))
				for j, match := range matches {
					value.([]any)[j] = match.value
				}
			} else {
				value = matches[0].value
			}
			data, err := json.Marshal(value)
			if err != nil {
				return err
			}
			results[i] = string(data)
		}
		return nil
	})
	return results, err
}

func jsonDeletePath(root any, parsed jsonParsedPath) (any, int64) {
	var walk func(any, []jsonPathToken) (any, int64)
	walk = func(current any, tokens []jsonPathToken) (any, int64) {
		if len(tokens) == 0 {
			return current, 0
		}
		token := tokens[0]
		last := len(tokens) == 1
		switch typed := current.(type) {
		case map[string]any:
			keys := []string{token.field}
			if token.wildcard {
				keys = keys[:0]
				for key := range typed {
					keys = append(keys, key)
				}
				sort.Strings(keys)
			}
			var deleted int64
			for _, key := range keys {
				child, exists := typed[key]
				if !exists {
					continue
				}
				if last {
					delete(typed, key)
					deleted++
					continue
				}
				updated, count := walk(child, tokens[1:])
				if count > 0 {
					typed[key] = updated
					deleted += count
				}
			}
			return typed, deleted
		case []any:
			indices := []int{token.index}
			if token.wildcard {
				indices = indices[:0]
				for i := range typed {
					indices = append(indices, i)
				}
			}
			if last {
				valid := make([]int, 0, len(indices))
				for _, index := range indices {
					if index < 0 {
						index += len(typed)
					}
					if index >= 0 && index < len(typed) {
						valid = append(valid, index)
					}
				}
				sort.Sort(sort.Reverse(sort.IntSlice(valid)))
				for _, index := range valid {
					typed = append(typed[:index], typed[index+1:]...)
				}
				return typed, int64(len(valid))
			}
			var deleted int64
			for _, index := range indices {
				if index < 0 {
					index += len(typed)
				}
				if index < 0 || index >= len(typed) {
					continue
				}
				updated, count := walk(typed[index], tokens[1:])
				if count > 0 {
					typed[index] = updated
					deleted += count
				}
			}
			return typed, deleted
		default:
			return current, 0
		}
	}
	updated, deleted := walk(root, parsed.tokens)
	return updated, deleted
}

func (s *BotreonStore) JSONDel(key string, paths ...string) (int64, error) {
	if len(paths) == 0 {
		paths = []string{"."}
	} else if len(paths) > 1 {
		// RedisJSON 2.8 只应用第一个 path，多余参数被忽略。
		paths = paths[:1]
	}
	var deleted int64
	s.keyLockMgr.Lock(key)
	defer s.keyLockMgr.Unlock(key)
	err := s.retryUpdate(func(txn *badger.Txn) error {
		deleted = 0
		root, err := s.jsonReadInTxn(txn, key)
		if errors.Is(err, ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		for _, path := range paths {
			if path == "$" || path == "." || path == "" {
				if err := txn.Delete(TypeOfKeyGet(key)); err != nil {
					return err
				}
				if err := txn.Delete([]byte(s.jsonKey(key))); err != nil {
					return err
				}
				deleted++
				return nil
			}
			parsed, pathErr := jsonParsePath(path)
			if pathErr != nil {
				continue
			}
			updated, count := jsonDeletePath(root, parsed)
			if count > 0 {
				root = updated
				deleted += count
			}
		}
		if deleted > 0 {
			return s.jsonWriteInTxn(txn, key, root)
		}
		return nil
	}, 30, encodePropagateStringArgs([]byte("JSON.DEL"), append([]string{key}, paths...)))
	return deleted, err
}

func (s *BotreonStore) JSONType(key string, path string) (string, error) {
	if path == "" {
		path = "."
	}
	var result string
	err := s.jsonView(key, func(root any) error {
		matches, parsed, err := jsonLookup(root, path)
		if err != nil {
			return err
		}
		if parsed.jsonPath {
			values := make([]string, len(matches))
			for i, match := range matches {
				values[i] = jsonTypeOf(match.value)
			}
			data, marshalErr := json.Marshal(values)
			result = string(data)
			return marshalErr
		}
		result = jsonTypeOf(matches[0].value)
		return nil
	})
	return result, err
}

func (s *BotreonStore) JSONMGet(path string, keys ...string) ([]string, error) {
	results := make([]string, len(keys))
	for i, key := range keys {
		values, err := s.JSONGet(key, path)
		if err != nil || len(values) == 0 {
			continue
		}
		results[i] = values[0]
	}
	return results, nil
}

func (s *BotreonStore) JSONArrAppendResults(key, path string, values ...string) (JSONIntResults, error) {
	parsedValues := make([]any, len(values))
	for i, value := range values {
		parsed, err := jsonDecode([]byte(value))
		if err != nil {
			return JSONIntResults{}, err
		}
		parsedValues[i] = parsed
	}
	result := JSONIntResults{}
	err := s.jsonUpdate(key, encodePropagateStringArgs([]byte("JSON.ARRAPPEND"), append([]string{key, path}, values...)), func(root *any) error {
		matches, parsed, err := jsonLookup(*root, path)
		if err != nil {
			return err
		}
		result.JSONPath = parsed.jsonPath
		result.Values = make([]*int64, len(matches))
		for i, match := range matches {
			array, ok := match.value.([]any)
			if !ok {
				if !parsed.jsonPath {
					return errors.New("ERR path does not resolve to an array")
				}
				continue
			}
			array = append(array, parsedValues...)
			length := int64(len(array))
			result.Values[i] = &length
			switch parent := match.parent.(type) {
			case map[string]any:
				parent[match.field] = array
			case []any:
				parent[match.index] = array
			default:
				*root = array
			}
		}
		return nil
	})
	return result, err
}

func (s *BotreonStore) JSONArrAppend(key, path string, values ...string) (int64, error) {
	result, err := s.JSONArrAppendResults(key, path, values...)
	if err != nil || len(result.Values) == 0 || result.Values[0] == nil {
		return 0, err
	}
	return *result.Values[0], nil
}

func (s *BotreonStore) JSONArrLenResults(key, path string) (JSONIntResults, error) {
	if path == "" {
		path = "."
	}
	result := JSONIntResults{}
	err := s.jsonView(key, func(root any) error {
		matches, parsed, err := jsonLookup(root, path)
		if err != nil {
			return err
		}
		result.JSONPath = parsed.jsonPath
		result.Values = make([]*int64, len(matches))
		for i, match := range matches {
			if array, ok := match.value.([]any); ok {
				length := int64(len(array))
				result.Values[i] = &length
			} else if !parsed.jsonPath {
				return errors.New("ERR path does not resolve to an array")
			}
		}
		return nil
	})
	return result, err
}

func (s *BotreonStore) JSONArrLen(key, path string) (int64, error) {
	result, err := s.JSONArrLenResults(key, path)
	if err != nil || len(result.Values) == 0 || result.Values[0] == nil {
		return 0, err
	}
	return *result.Values[0], nil
}

func (s *BotreonStore) JSONObjKeysResults(key, path string) (JSONKeysResults, error) {
	if path == "" {
		path = "."
	}
	result := JSONKeysResults{}
	err := s.jsonView(key, func(root any) error {
		matches, parsed, err := jsonLookup(root, path)
		if err != nil {
			return err
		}
		result.JSONPath = parsed.jsonPath
		result.Values = make([][]string, len(matches))
		result.Null = make([]bool, len(matches))
		for i, match := range matches {
			object, ok := match.value.(map[string]any)
			if !ok {
				result.Null[i] = true
				if !parsed.jsonPath {
					return errors.New("ERR path does not resolve to an object")
				}
				continue
			}
			keys := make([]string, 0, len(object))
			for key := range object {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			result.Values[i] = keys
		}
		return nil
	})
	return result, err
}

func (s *BotreonStore) JSONObjKeys(key, path string) ([]string, error) {
	result, err := s.JSONObjKeysResults(key, path)
	if err != nil || len(result.Values) == 0 {
		return nil, err
	}
	return result.Values[0], nil
}

func jsonBigNumber(value json.Number) (*big.Float, bool, error) {
	number, ok := new(big.Float).SetPrec(64).SetString(value.String())
	if !ok {
		return nil, false, errors.New("invalid number")
	}
	integer := !strings.ContainsAny(value.String(), ".eE")
	return number, integer, nil
}

func jsonFormatResult(value *big.Float, forceFloat bool) string {
	asFloat, _ := value.Float64()
	text := strconv.FormatFloat(asFloat, 'f', -1, 64)
	if forceFloat && !strings.ContainsAny(text, ".eE") {
		text += ".0"
	}
	return text
}

func (s *BotreonStore) JSONNumOperate(key, path, operand string, multiply bool) (string, error) {
	delta, deltaInteger, err := jsonBigNumber(json.Number(operand))
	if err != nil {
		return "", err
	}
	var response string
	err = s.jsonUpdate(key, encodePropagateCommand([]byte(map[bool]string{false: "JSON.NUMINCRBY", true: "JSON.NUMMULTBY"}[multiply]), []byte(key), []byte(path), []byte(operand)), func(root *any) error {
		matches, parsed, err := jsonLookup(*root, path)
		if err != nil {
			return err
		}
		results := make([]any, len(matches))
		for i, match := range matches {
			number, ok := match.value.(json.Number)
			if !ok {
				if !parsed.jsonPath {
					return errors.New("ERR value at path is not a number")
				}
				continue
			}
			current, currentInteger, parseErr := jsonBigNumber(number)
			if parseErr != nil {
				return parseErr
			}
			var text string
			if currentInteger && deltaInteger {
				// 整数路径按 long double 保留 64 位尾数，避免大整数先被 float64 截断。
				var computed *big.Float
				if multiply {
					computed = new(big.Float).SetPrec(64).Mul(current, delta)
				} else {
					computed = new(big.Float).SetPrec(64).Add(current, delta)
				}
				text = jsonFormatResult(computed, false)
			} else {
				// RedisJSON 的浮点路径采用 double 算术与 JSON 序列化。
				currentFloat, _ := strconv.ParseFloat(number.String(), 64)
				deltaFloat, _ := strconv.ParseFloat(operand, 64)
				if multiply {
					currentFloat *= deltaFloat
				} else {
					currentFloat += deltaFloat
				}
				text = strconv.FormatFloat(currentFloat, 'f', -1, 64)
				if !strings.ContainsAny(text, ".eE") {
					text += ".0"
				}
			}
			results[i] = json.Number(text)
			switch parent := match.parent.(type) {
			case map[string]any:
				parent[match.field] = json.Number(text)
			case []any:
				parent[match.index] = json.Number(text)
			default:
				*root = json.Number(text)
			}
		}
		var value any = results
		if !parsed.jsonPath {
			value = results[0]
		}
		data, marshalErr := json.Marshal(value)
		response = string(data)
		return marshalErr
	})
	return response, err
}

func (s *BotreonStore) JSONNumIncrBy(key, path string, increment float64) (float64, error) {
	text, err := s.JSONNumOperate(key, path, strconv.FormatFloat(increment, 'f', -1, 64), false)
	if err != nil {
		return 0, err
	}
	var value float64
	if strings.HasPrefix(text, "[") {
		var values []float64
		if err := json.Unmarshal([]byte(text), &values); err != nil || len(values) == 0 {
			return 0, err
		}
		return values[0], nil
	}
	err = json.Unmarshal([]byte(text), &value)
	return value, err
}

func (s *BotreonStore) JSONNumMultBy(key, path string, multiplier float64) (float64, error) {
	text, err := s.JSONNumOperate(key, path, strconv.FormatFloat(multiplier, 'f', -1, 64), true)
	if err != nil {
		return 0, err
	}
	var value float64
	if strings.HasPrefix(text, "[") {
		var values []float64
		if err := json.Unmarshal([]byte(text), &values); err != nil || len(values) == 0 {
			return 0, err
		}
		return values[0], nil
	}
	err = json.Unmarshal([]byte(text), &value)
	return value, err
}

func (s *BotreonStore) JSONClear(key, path string) (int64, error) {
	if path == "" {
		path = "."
	}
	var cleared int64
	err := s.jsonUpdate(key, encodePropagateCommand([]byte("JSON.CLEAR"), []byte(key), []byte(path)), func(root *any) error {
		cleared = 0
		matches, _, err := jsonLookup(*root, path)
		if err != nil {
			return err
		}
		for _, match := range matches {
			var replacement any
			switch match.value.(type) {
			case map[string]any:
				replacement = map[string]any{}
			case []any:
				replacement = []any{}
			case json.Number, float64, float32, int, int64:
				replacement = json.Number("0")
			default:
				continue
			}
			cleared++
			switch parent := match.parent.(type) {
			case map[string]any:
				parent[match.field] = replacement
			case []any:
				parent[match.index] = replacement
			default:
				*root = replacement
			}
		}
		return nil
	})
	return cleared, err
}

func (s *BotreonStore) JSONDebugMemoryResults(key, path string) (JSONIntResults, error) {
	if path == "" {
		path = "."
	}
	result := JSONIntResults{}
	err := s.jsonView(key, func(root any) error {
		matches, parsed, err := jsonLookup(root, path)
		if err != nil {
			return err
		}
		result.JSONPath = parsed.jsonPath
		result.Values = make([]*int64, len(matches))
		for i, match := range matches {
			data, marshalErr := json.Marshal(match.value)
			if marshalErr != nil {
				return marshalErr
			}
			size := int64(len(data))
			result.Values[i] = &size
		}
		return nil
	})
	return result, err
}

func (s *BotreonStore) JSONDebugMemory(key, path string) (int64, error) {
	result, err := s.JSONDebugMemoryResults(key, path)
	if err != nil || len(result.Values) == 0 {
		return 0, err
	}
	return *result.Values[0], nil
}

//nolint:unused // 供旧 store 测试的路径错误分类使用。
func jsonDetailedPathError(root any, path string) error {
	parsed, err := jsonParsePath(path)
	if err != nil {
		return err
	}
	current := root
	for _, token := range parsed.tokens {
		switch token.kind {
		case 'f':
			object, ok := current.(map[string]any)
			if !ok {
				return fmt.Errorf("path not traversable: %s", token.field)
			}
			value, exists := object[token.field]
			if !exists {
				return fmt.Errorf("path not found: %s", token.field)
			}
			current = value
		case 'i':
			array, ok := current.([]any)
			if !ok {
				return fmt.Errorf("path not traversable: [%d]", token.index)
			}
			index := token.index
			if index < 0 {
				index += len(array)
			}
			if index < 0 || index >= len(array) {
				return fmt.Errorf("array index out of range: %d", token.index)
			}
			current = array[index]
		}
	}
	return errors.New("path not found")
}

// getValueByPath is retained for store-level regression tests and older callers.
//
//nolint:unused
func getValueByPath(root any, path string) (any, error) {
	if path == "" {
		return root, nil
	}
	matches, _, err := jsonLookup(root, path)
	if err != nil {
		return nil, err
	}
	if len(matches) == 0 {
		return nil, jsonDetailedPathError(root, path)
	}
	return matches[0].value, nil
}

//nolint:unused // 旧 store 测试使用。
func getJSONType(value any) string { return jsonTypeOf(value) }
