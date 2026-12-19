package store

import (
	"errors"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// keyIsAliveInTxn reports whether key exists and its primary value key has
// not expired. Badger expires only the key carrying the TTL (STRING value,
// LIST length, HASH count, SET count, zset meta, ...), so TYPE_ can outlive
// it; Redis treats such a key as non-existent.
func (s *BotreonStore) keyIsAliveInTxn(txn *badger.Txn, key string) (bool, string, error) {
	item, err := txn.Get(TypeOfKeyGet(key))
	if errors.Is(err, badger.ErrKeyNotFound) {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	val, err := item.ValueCopy(nil)
	if err != nil {
		return false, "", err
	}
	keyType := string(val)
	vk, err := s.getKeyValueKey(key, keyType)
	if err != nil {
		// Unknown/legacy type: treat as alive to avoid hiding keys.
		return true, keyType, nil
	}
	if _, err := txn.Get(vk); err != nil {
		if errors.Is(err, badger.ErrKeyNotFound) {
			return false, keyType, nil
		}
		return false, keyType, err
	}
	return true, keyType, nil
}

// checkKeyTypeOrAbsent returns ErrWrongType when zSetName is a live non-zset
// key; expired/absent keys are allowed (callers treat missing meta as empty).
func (s *BotreonStore) checkKeyTypeOrAbsent(txn *badger.Txn, zSetName string) error {
	alive, keyType, err := s.keyIsAliveInTxn(txn, zSetName)
	if err != nil {
		return err
	}
	if !alive {
		return nil
	}
	if keyType != KeyTypeSortedSet {
		return ErrWrongType
	}
	return nil
}

// checkLiveKeyType validates that key is either absent, expired (treated as
// absent), or holds expectedType. Returns (alive, err). If the key holds a
// different live type, ErrWrongType is returned.
func (s *BotreonStore) checkLiveKeyType(txn *badger.Txn, key, expectedType string) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, key)
	if err != nil {
		return false, err
	}
	if !alive {
		return false, nil
	}
	if keyType != expectedType {
		return false, ErrWrongType
	}
	return true, nil
}

// setEntryPreserveTTL writes key=val in txn while keeping any unexpired
// expiration already present on the key. Redis container mutations keep the
// key's TTL; a plain txn.Set would silently clear it.
func setEntryPreserveTTL(txn *badger.Txn, key, val []byte) error {
	var expiresAt uint64
	item, err := txn.Get(key)
	switch {
	case err == nil:
		expiresAt = item.ExpiresAt()
	case errors.Is(err, badger.ErrKeyNotFound):
	default:
		return err
	}
	e := badger.NewEntry(key, val)
	if expiresAt > 0 && expiresAt > uint64(time.Now().Unix()) {
		e.ExpiresAt = expiresAt
	}
	return txn.SetEntry(e)
}

// zsetAliveInTxn reports whether zsetName is a live sorted set. Returns
// ErrWrongType when a live key of another type occupies the name. Expired
// meta keys (Badger drops them) make the zset absent even if stash index/data
// keys still linger.
func (s *BotreonStore) zsetAliveInTxn(txn *badger.Txn, zSetName string) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, zSetName)
	if err != nil {
		return false, err
	}
	if !alive {
		return false, nil
	}
	if keyType != KeyTypeSortedSet {
		return false, ErrWrongType
	}
	return true, nil
}

// purgeExpiredZSet removes lingering member/index keys of an expired zset
// (meta key no longer exists) so a subsequent ZADD cannot resurrect old
// members.
func purgeExpiredZSet(txn *badger.Txn, zSetName string) error {
	return deleteByPrefix(txn, []byte(prefixKeySortedSetBytes+zSetName+":"))
}

// zsetReadableInTxn reports whether zsetName is a live sorted set that can be
// scanned. Expired/absent keys return false (treated as empty); a live key of
// another type returns ErrWrongType.
func (s *BotreonStore) zsetReadableInTxn(txn *badger.Txn, zSetName string) (bool, error) {
	alive, keyType, err := s.keyIsAliveInTxn(txn, zSetName)
	if err != nil {
		return false, err
	}
	if !alive {
		return false, nil
	}
	if keyType != KeyTypeSortedSet {
		return false, ErrWrongType
	}
	return true, nil
}
