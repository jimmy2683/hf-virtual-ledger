/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"bytes"
	"crypto/sha256"

	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/core/aclmgmt/resources"
	"github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/internal/peer/shardlog/shardlogpb"
	"github.com/hyperledger/fabric/msp"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"
)

// ACLProvider checks a channel's access control list
type ACLProvider interface {
	CheckACL(resName string, channelID string, idinfo any) error
}

// IdentityDeserializerProvider returns the identity deserializer of a channel
type IdentityDeserializerProvider interface {
	IdentityDeserializer(channelID string) (msp.IdentityDeserializer, error)
}

// reservation is what a verified reserve request contributes to a shard log
type reservation struct {
	txID     string
	creator  []byte
	readKeys []string
	writes   []*shardlogpb.Write
	parents  []string // producers of the speculative reads in the shard's namespace
	prpHash  []byte   // SHA-256 of the endorsed proposal response payload
}

// checkProposal unpacks a signed proposal for shard on channel and checks that
// its creator may propose on the channel (which also verifies its signature) and
// that its transaction ID is derived from its nonce and creator
func checkProposal(acl ACLProvider, channel, shard string, signedProposalBytes []byte) (*endorser.UnpackedProposal, *pb.SignedProposal, error) {
	sp := &pb.SignedProposal{}
	if err := proto.Unmarshal(signedProposalBytes, sp); err != nil {
		return nil, nil, errors.Wrap(err, "malformed signed proposal")
	}
	up, err := endorser.UnpackProposal(sp)
	if err != nil {
		return nil, nil, errors.WithMessage(err, "malformed proposal")
	}
	if up.ChannelID() != channel {
		return nil, nil, errors.Errorf("proposal is for channel %q, not %q", up.ChannelID(), channel)
	}
	if up.ChaincodeName != shard {
		return nil, nil, errors.Errorf("proposal invokes chaincode %q, not shard %q", up.ChaincodeName, shard)
	}
	if err := protoutil.CheckTxID(up.TxID(), up.SignatureHeader.GetNonce(), up.SignatureHeader.GetCreator()); err != nil {
		return nil, nil, err
	}
	if err := acl.CheckACL(resources.Peer_Propose, channel, sp); err != nil {
		return nil, nil, errors.WithMessage(err, "proposal creator may not propose on the channel")
	}
	return up, sp, nil
}

// verifyReservation checks a reserve request and extracts the reservation from the
// endorsed payload, so that only writes an endorser signed for a proposal the
// client signed can enter the log
func verifyReservation(acl ACLProvider, deserializers IdentityDeserializerProvider, req *shardlogpb.ReserveRequest) (*reservation, error) {
	channel, shard := req.GetChannel(), req.GetShard()
	up, _, err := checkProposal(acl, channel, shard, req.GetSignedProposal())
	if err != nil {
		return nil, err
	}

	resp := &pb.ProposalResponse{}
	if err := proto.Unmarshal(req.GetProposalResponse(), resp); err != nil {
		return nil, errors.Wrap(err, "malformed proposal response")
	}
	if status := resp.GetResponse().GetStatus(); status < 200 || status >= 400 {
		return nil, errors.Errorf("proposal response has status %d", status)
	}
	endorsement := resp.GetEndorsement()
	if endorsement == nil {
		return nil, errors.New("proposal response is not endorsed")
	}
	deserializer, err := deserializers.IdentityDeserializer(channel)
	if err != nil {
		return nil, err
	}
	endorserID, err := deserializer.DeserializeIdentity(endorsement.GetEndorser())
	if err != nil {
		return nil, errors.WithMessage(err, "endorser is not a member of the channel")
	}
	if err := endorserID.Validate(); err != nil {
		return nil, errors.WithMessage(err, "endorser identity is not valid")
	}
	if err := endorserID.Verify(append(append([]byte(nil), resp.GetPayload()...), endorsement.GetEndorser()...), endorsement.GetSignature()); err != nil {
		return nil, errors.WithMessage(err, "endorsement signature is not valid")
	}

	prp, err := protoutil.UnmarshalProposalResponsePayload(resp.GetPayload())
	if err != nil {
		return nil, errors.WithMessage(err, "malformed proposal response payload")
	}
	if !bytes.Equal(prp.GetProposalHash(), up.ProposalHash) {
		return nil, errors.New("proposal response is not for this proposal")
	}
	action, err := protoutil.UnmarshalChaincodeAction(prp.GetExtension())
	if err != nil {
		return nil, errors.WithMessage(err, "malformed chaincode action")
	}
	txRWSet := &rwsetutil.TxRwSet{}
	if err := txRWSet.FromProtoBytes(action.GetResults()); err != nil {
		return nil, errors.WithMessage(err, "malformed read-write set")
	}

	prpHash := sha256.Sum256(resp.GetPayload())
	r := &reservation{txID: up.TxID(), creator: up.SignatureHeader.GetCreator(), prpHash: prpHash[:]}
	parents := map[string]bool{}
	for _, ns := range txRWSet.NsRwSets {
		if ns.NameSpace != shard {
			continue
		}
		for _, read := range ns.KvRwSet.GetReads() {
			r.readKeys = append(r.readKeys, read.GetKey())
			if producer := read.GetSpec().GetProducerTxId(); producer != "" && !parents[producer] {
				parents[producer] = true
				r.parents = append(r.parents, producer)
			}
		}
		for _, w := range ns.KvRwSet.GetWrites() {
			r.writes = append(r.writes, &shardlogpb.Write{
				Namespace: shard,
				Key:       w.GetKey(),
				Value:     w.GetValue(),
				IsDelete:  w.GetIsDelete(),
			})
		}
	}
	return r, nil
}
