/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"io"
	"os"
	"path/filepath"

	"github.com/pkg/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

// raftStorage keeps a Raft member's term, vote, log and snapshots on disk (an
// etcd write-ahead log and snapshot files, synced before Raft may act on them,
// issue R-08) and in memory for Raft to read. It follows the orderer's
// etcdraft storage; the peer does not import the orderer.
type raftStorage struct {
	ram *raft.MemoryStorage
	wal *wal.WAL
	// nil for a member kept only in memory (tests)
	snap *snap.Snapshotter
	// entries kept in memory behind a snapshot, for followers slightly behind it
	catchUp uint64
}

// newMemoryRaftStorage returns storage that keeps nothing on disk: a member that
// restarts with it must not rejoin its group, so it is for tests only
func newMemoryRaftStorage() *raftStorage {
	return &raftStorage{ram: raft.NewMemoryStorage(), catchUp: 64}
}

// openRaftStorage opens, or creates, the storage in dir. It returns the snapshot
// it restored, if any, and whether the directory held a write-ahead log.
func openRaftStorage(dir string, catchUp uint64) (*raftStorage, *raftpb.Snapshot, bool, error) {
	walDir, snapDir := filepath.Join(dir, "wal"), filepath.Join(dir, "snap")
	if err := os.MkdirAll(snapDir, 0o750); err != nil {
		return nil, nil, false, errors.Wrapf(err, "creating %s", snapDir)
	}
	lg := zap.NewNop()
	sn := snap.New(lg, snapDir)
	snapshot, err := sn.Load()
	if err != nil && !errors.Is(err, snap.ErrNoSnapshot) {
		return nil, nil, false, errors.Wrap(err, "loading the shard log's raft snapshot")
	}
	existed := wal.Exist(walDir)
	if !existed {
		w, err := wal.Create(lg, walDir, nil)
		if err != nil {
			return nil, nil, false, errors.Wrapf(err, "creating the write-ahead log in %s", walDir)
		}
		if err := w.Close(); err != nil {
			return nil, nil, false, err
		}
	}
	walSnap := &walpb.Snapshot{}
	if snapshot != nil {
		walSnap.Index, walSnap.Term = proto.Uint64(snapshot.GetMetadata().GetIndex()), proto.Uint64(snapshot.GetMetadata().GetTerm())
	}
	var w *wal.WAL
	var hs *raftpb.HardState
	var entries []*raftpb.Entry
	for repaired := false; ; repaired = true {
		if w, err = wal.Open(lg, walDir, walSnap); err != nil {
			return nil, nil, false, errors.Wrap(err, "opening the write-ahead log")
		}
		if _, hs, entries, err = w.ReadAll(); err == nil {
			break
		}
		_ = w.Close()
		// a crash in the middle of a write leaves a torn last record: cut it off once
		if repaired || !errors.Is(err, io.ErrUnexpectedEOF) || !wal.Repair(lg, walDir) {
			return nil, nil, false, errors.Wrap(err, "reading the write-ahead log")
		}
	}
	ram := raft.NewMemoryStorage()
	if snapshot != nil {
		if err := ram.ApplySnapshot(snapshot); err != nil {
			return nil, nil, false, err
		}
	}
	if err := ram.SetHardState(hs); err != nil {
		return nil, nil, false, err
	}
	if err := ram.Append(entries); err != nil {
		return nil, nil, false, err
	}
	return &raftStorage{ram: ram, wal: w, snap: sn, catchUp: catchUp}, snapshot, existed, nil
}

// save persists what a Ready asks to persist, then makes it readable to Raft:
// the snapshot first (so that the entries after it can follow), then the
// hard state and the entries, synced when Raft says it must
func (s *raftStorage) save(hs *raftpb.HardState, entries []*raftpb.Entry, snapshot *raftpb.Snapshot) error {
	if s.wal != nil {
		if !raft.IsEmptySnap(snapshot) {
			if err := s.persistSnapshot(snapshot); err != nil {
				return err
			}
		}
		if err := s.wal.Save(hs, entries); err != nil {
			return errors.Wrap(err, "writing the shard log's raft log")
		}
	}
	if !raft.IsEmptySnap(snapshot) {
		if err := s.ram.ApplySnapshot(snapshot); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
			return err
		}
	}
	if !raft.IsEmptyHardState(hs) {
		if err := s.ram.SetHardState(hs); err != nil {
			return err
		}
	}
	return s.ram.Append(entries)
}

func (s *raftStorage) persistSnapshot(snapshot *raftpb.Snapshot) error {
	if err := s.wal.SaveSnapshot(&walpb.Snapshot{
		Index:     proto.Uint64(snapshot.GetMetadata().GetIndex()),
		Term:      proto.Uint64(snapshot.GetMetadata().GetTerm()),
		ConfState: snapshot.GetMetadata().GetConfState(),
	}); err != nil {
		return errors.Wrap(err, "recording the snapshot in the write-ahead log")
	}
	if err := s.snap.SaveSnap(snapshot); err != nil {
		return errors.Wrap(err, "writing the snapshot")
	}
	return s.wal.ReleaseLockTo(snapshot.GetMetadata().GetIndex())
}

// takeSnapshot records data, the state applied up to index, as a snapshot and
// drops the entries before it, except the last catchUp
func (s *raftStorage) takeSnapshot(index uint64, cs *raftpb.ConfState, data []byte) error {
	snapshot, err := s.ram.CreateSnapshot(index, cs, data)
	if err != nil {
		if errors.Is(err, raft.ErrSnapOutOfDate) {
			return nil
		}
		return err
	}
	if s.wal != nil {
		if err := s.persistSnapshot(snapshot); err != nil {
			return err
		}
	}
	if index > s.catchUp {
		if err := s.ram.Compact(index - s.catchUp); err != nil && !errors.Is(err, raft.ErrCompacted) {
			return err
		}
	}
	return nil
}

func (s *raftStorage) close() error {
	if s.wal != nil {
		return s.wal.Close()
	}
	return nil
}
