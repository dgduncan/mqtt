// SPDX-License-Identifier: MIT

package cluster

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	bolt "go.etcd.io/bbolt"
)

// OpenRaftStore configures an fsynced voter log, stable state and snapshots.
// The directory belongs to one stable voter ID and one protocol mode. Close
// the returned handle after the cluster stops.
func OpenRaftStore(dir string, opts *Options, namespaced bool) (io.Closer, error) {
	if opts.NodeName == "" || dir == "" {
		return nil, errors.New("a voter name and data directory are required")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	snapshots, err := raft.NewFileSnapshotStore(dir, 3, io.Discard)
	if err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(dir, "registry.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{logBucket, stableBucket, identityBucket} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		b := tx.Bucket(identityBucket)
		id := []byte("legacy/" + opts.NodeName)
		if namespaced {
			id = []byte("namespace-v1/" + opts.NodeName)
		}
		if prev := b.Get(identityBucket); prev != nil && !bytes.Equal(prev, id) {
			return errors.New("Raft directory belongs to another voter or namespace protocol")
		}
		return b.Put(identityBucket, id)
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	s := &boltRaftStore{db: db}
	opts.RaftLogStore, opts.RaftStableStore, opts.RaftSnapshotStore = s, s, snapshots
	return db, nil
}

var logBucket = []byte("log")
var stableBucket = []byte("stable")
var identityBucket = []byte("identity")

type boltRaftStore struct{ db *bolt.DB }

func (s *boltRaftStore) index(first bool) (index uint64, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		cur := tx.Bucket(logBucket).Cursor()
		var key []byte
		if first {
			key, _ = cur.First()
		} else {
			key, _ = cur.Last()
		}
		if key != nil {
			index = binary.BigEndian.Uint64(key)
		}
		return nil
	})
	return
}
func (s *boltRaftStore) FirstIndex() (uint64, error) { return s.index(true) }
func (s *boltRaftStore) LastIndex() (uint64, error)  { return s.index(false) }
func (s *boltRaftStore) GetLog(index uint64, l *raft.Log) error {
	return s.db.View(func(tx *bolt.Tx) error {
		val := tx.Bucket(logBucket).Get(binary.BigEndian.AppendUint64(nil, index))
		if val == nil {
			return raft.ErrLogNotFound
		}
		*l = raft.Log{}
		return json.Unmarshal(val, l)
	})
}
func (s *boltRaftStore) StoreLog(l *raft.Log) error { return s.StoreLogs([]*raft.Log{l}) }
func (s *boltRaftStore) StoreLogs(logs []*raft.Log) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(logBucket)
		for _, l := range logs {
			data, err := json.Marshal(l)
			if err != nil {
				return err
			}
			if err = b.Put(binary.BigEndian.AppendUint64(nil, l.Index), data); err != nil {
				return err
			}
		}
		return nil
	})
}
func (s *boltRaftStore) DeleteRange(lo, hi uint64) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		cur := tx.Bucket(logBucket).Cursor()
		for k, _ := cur.Seek(binary.BigEndian.AppendUint64(nil, lo)); k != nil && binary.BigEndian.Uint64(k) <= hi; k, _ = cur.Next() {
			if err := cur.Delete(); err != nil {
				return err
			}
		}
		return nil
	})
}
func (s *boltRaftStore) Set(k, v []byte) error {
	return s.db.Update(func(tx *bolt.Tx) error { return tx.Bucket(stableBucket).Put(k, v) })
}
func (s *boltRaftStore) Get(k []byte) (val []byte, err error) {
	err = s.db.View(func(tx *bolt.Tx) error { val = bytes.Clone(tx.Bucket(stableBucket).Get(k)); return nil })
	return
}
func (s *boltRaftStore) SetUint64(k []byte, v uint64) error {
	return s.Set(k, binary.BigEndian.AppendUint64(nil, v))
}
func (s *boltRaftStore) GetUint64(k []byte) (uint64, error) {
	b, err := s.Get(k)
	if err != nil || len(b) == 0 {
		return 0, err
	}
	if len(b) != 8 {
		return 0, errors.New("invalid Raft stable integer")
	}
	return binary.BigEndian.Uint64(b), nil
}
