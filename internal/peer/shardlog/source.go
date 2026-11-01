/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"context"

	cb "github.com/hyperledger/fabric-protos-go-apiv2/common"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"
)

// LocalSource subscribes to the logs of a sequencer in the same process, for the
// sequencing peer's own endorser
type LocalSource struct {
	Sequencer *Sequencer
}

type localStream struct {
	entries chan *shardlogpb.LogEntry
	errs    chan error
}

func (s *localStream) Recv() (*shardlogpb.LogEntry, error) {
	select {
	case e := <-s.entries:
		return e, nil
	case err := <-s.errs:
		return nil, err
	}
}

// Subscribe implements Source
func (s *LocalSource) Subscribe(ctx context.Context, channel, shard string, epoch, from uint64) (EntryStream, error) {
	l, err := s.Sequencer.shardLog(channel, shard)
	if err != nil {
		return nil, err
	}
	if epoch != l.epoch {
		from = 0 // starts with a snapshot, which tells the subscriber the epoch
	}
	stream := &localStream{entries: make(chan *shardlogpb.LogEntry), errs: make(chan error, 1)}
	go func() {
		err := streamEntries(ctx, l, from, func(e *shardlogpb.LogEntry) error {
			select {
			case stream.entries <- e:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err == nil {
			err = ctx.Err()
		}
		stream.errs <- err
	}()
	return stream, nil
}

// Signer signs subscription requests
type Signer interface {
	Sign(message []byte) ([]byte, error)
	Serialize() ([]byte, error)
}

// RemoteSource subscribes to a sequencer over gRPC with signed requests
type RemoteSource struct {
	Client shardlogpb.ShardLogClient
	Signer Signer
}

// Subscribe implements Source
func (s *RemoteSource) Subscribe(ctx context.Context, channel, shard string, epoch, from uint64) (EntryStream, error) {
	env, err := protoutil.CreateSignedEnvelope(cb.HeaderType_MESSAGE, channel, s.Signer, &shardlogpb.SubscribeInfo{
		Channel:   channel,
		Shard:     shard,
		Epoch:     epoch,
		FromIndex: from,
	}, 0, 0)
	if err != nil {
		return nil, errors.WithMessage(err, "signing subscription")
	}
	envBytes, err := proto.Marshal(env)
	if err != nil {
		return nil, err
	}
	return s.Client.Subscribe(ctx, &shardlogpb.SubscribeRequest{Envelope: envBytes})
}
