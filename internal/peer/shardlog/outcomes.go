/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"
	"time"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	commonledger "github.com/hyperledger/fabric/common/ledger"
	"github.com/hyperledger/fabric/internal/pkg/txflags"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
)

// BlockLedger is the part of a channel's ledger the shard log reads. A height
// above a block means that the block's writes are in the state database: the
// ledger commits both under one lock.
type BlockLedger interface {
	GetBlockchainInfo() (*cb.BlockchainInfo, error)
	GetBlocksIterator(startBlockNumber uint64) (commonledger.ResultsIterator, error)
}

// Ledgers returns the ledger of a channel this peer has joined
type Ledgers interface {
	Ledger(channel string) (BlockLedger, error)
}

func ledgerHeight(ledgers Ledgers, channel string) (uint64, error) {
	l, err := ledgers.Ledger(channel)
	if err != nil {
		return 0, err
	}
	info, err := l.GetBlockchainInfo()
	if err != nil {
		return 0, err
	}
	return info.GetHeight(), nil
}

// txOutcome is the validation result of one transaction in a block
type txOutcome struct {
	txID  string
	valid bool
}

// blockOutcomes returns the outcomes of a block's endorser transactions, in block
// order. Duplicates of an earlier transaction ID are left out: they say nothing
// about the transaction that first used the ID.
func blockOutcomes(block *cb.Block) []txOutcome {
	var flags txflags.ValidationFlags
	if metadata := block.GetMetadata().GetMetadata(); len(metadata) > int(cb.BlockMetadataIndex_TRANSACTIONS_FILTER) {
		flags = metadata[cb.BlockMetadataIndex_TRANSACTIONS_FILTER]
	}
	var outcomes []txOutcome
	for i, data := range block.GetData().GetData() {
		if i >= len(flags) {
			break
		}
		code := flags.Flag(i)
		if code == pb.TxValidationCode_DUPLICATE_TXID {
			continue
		}
		env, err := protoutil.UnmarshalEnvelope(data)
		if err != nil {
			continue
		}
		chdr, err := protoutil.ChannelHeader(env)
		if err != nil || chdr.GetType() != int32(cb.HeaderType_ENDORSER_TRANSACTION) || chdr.GetTxId() == "" {
			continue
		}
		outcomes = append(outcomes, txOutcome{txID: chdr.GetTxId(), valid: code == pb.TxValidationCode_VALID})
	}
	return outcomes
}

// watchOutcomes reads the blocks that this peer commits on channel, from the
// ledger height when the channel's ledger is first available, and resolves the
// reservations they contain, until ctx is done
func (s *Sequencer) watchOutcomes(ctx context.Context, channel string, ledgers Ledgers, retryDelay time.Duration) {
	var cursor blockCursor
	for ctx.Err() == nil {
		err := s.readOutcomes(ctx, channel, ledgers, &cursor)
		if ctx.Err() != nil {
			return
		}
		logger.Debugw("Commit outcomes not available; retrying", "channel", channel, "error", err)
		select {
		case <-time.After(retryDelay):
		case <-ctx.Done():
			return
		}
	}
}

// blockCursor is the next block to read, once the ledger has been seen
type blockCursor struct {
	next     uint64
	attached bool
}

// readOutcomes reads blocks of channel from the cursor until the iterator fails or
// ctx is done, advancing the cursor past every block it resolved
func (s *Sequencer) readOutcomes(ctx context.Context, channel string, ledgers Ledgers, cursor *blockCursor) error {
	l, err := ledgers.Ledger(channel)
	if err != nil {
		return err
	}
	if !cursor.attached {
		info, err := l.GetBlockchainInfo()
		if err != nil {
			return err
		}
		cursor.next, cursor.attached = info.GetHeight(), true
		logger.Infow("Reading commit outcomes", "channel", channel, "fromBlock", cursor.next)
	}
	itr, err := l.GetBlocksIterator(cursor.next)
	if err != nil {
		return err
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		// unblocks Next
		select {
		case <-ctx.Done():
		case <-stop:
		}
		itr.Close()
	}()
	for {
		result, err := itr.Next()
		if err != nil {
			return err
		}
		block, ok := result.(*cb.Block)
		if !ok || block == nil {
			return errors.New("block iterator closed")
		}
		s.resolveBlock(channel, block.GetHeader().GetNumber(), blockOutcomes(block))
		cursor.next = block.GetHeader().GetNumber() + 1
	}
}

// resolveBlock records the outcomes of a committed block in the logs of channel's shards
func (s *Sequencer) resolveBlock(channel string, block uint64, outcomes []txOutcome) {
	if len(outcomes) == 0 {
		return
	}
	for key := range s.slots {
		if key.channel != channel {
			continue
		}
		l := s.serving(key)
		if l == nil || l.raft != nil {
			continue // a Raft group's leader resolves its own log
		}
		committed, dropped := l.resolveBlock(block, outcomes)
		if len(committed)+len(dropped) > 0 {
			logger.Debugw("Resolved reservations", "channel", channel, "shard", key.shard, "block", block, "committed", len(committed), "dropped", len(dropped))
		}
	}
}
