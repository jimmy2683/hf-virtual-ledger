/*
Copyright the Hyperledger Fabric contributors. All rights reserved.

SPDX-License-Identifier: Apache-2.0
*/

package shardlog

import (
	"bytes"
	"crypto/sha256"

	mspproto "github.com/hyperledger/fabric-protos-go-apiv2/msp"
	pb "github.com/hyperledger/fabric-protos-go-apiv2/peer"
	"github.com/hyperledger/fabric/core/aclmgmt/resources"
	"github.com/hyperledger/fabric/core/endorser"
	"github.com/hyperledger/fabric/core/ledger/kvledger/txmgmt/rwsetutil"
	"github.com/hyperledger/fabric/core/ledger/speculative"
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

// bytes is what the reservation will hold in the shard log: its entry (the
// transaction ID and writes) and its state (creator, payload hash, parents)
func (r *reservation) bytes() int64 {
	n := int64(len(r.txID)+len(r.creator)+len(r.prpHash)) + writesBytes(r.writes)
	for _, p := range r.parents {
		n += int64(len(p))
	}
	return n
}

// keys is the number of keys the reservation read or wrote in the shard
func (r *reservation) keys() int {
	return len(r.readKeys) + len(r.writes)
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

// requirePeerRole fails unless id is a peer of its organisation. Telling peers
// from clients needs NodeOUs in the organisation's MSP.
func requirePeerRole(id msp.Identity) error {
	role, err := proto.Marshal(&mspproto.MSPRole{MspIdentifier: id.GetMSPIdentifier(), Role: mspproto.MSPRole_PEER})
	if err != nil {
		return err
	}
	return id.SatisfiesPrincipal(&mspproto.MSPPrincipal{PrincipalClassification: mspproto.MSPPrincipal_ROLE, Principal: role})
}

// reservationEndorsements returns the endorsements a reserve request carries:
// its endorsements field, or else the proposal response's own endorsement
func reservationEndorsements(req *shardlogpb.ReserveRequest, resp *pb.ProposalResponse) ([]*pb.Endorsement, error) {
	if len(req.GetEndorsements()) == 0 {
		if resp.GetEndorsement() == nil {
			return nil, errors.New("proposal response is not endorsed")
		}
		return []*pb.Endorsement{resp.GetEndorsement()}, nil
	}
	endorsements := make([]*pb.Endorsement, 0, len(req.GetEndorsements()))
	for i, b := range req.GetEndorsements() {
		e := &pb.Endorsement{}
		if err := proto.Unmarshal(b, e); err != nil {
			return nil, errors.Wrapf(err, "malformed endorsement %d", i)
		}
		endorsements = append(endorsements, e)
	}
	return endorsements, nil
}

// verifyEndorsements checks that every endorsement of payload comes from a peer of
// an organisation of the channel, and that together they satisfy the shard
// chaincode's endorsement policy, as validation will require at commit time. The
// policy evaluation verifies the signatures it relies on.
func verifyEndorsements(resources VerifierResources, channel, shard string, payload []byte, endorsements []*pb.Endorsement) error {
	deserializer, err := resources.IdentityDeserializer(channel)
	if err != nil {
		return err
	}
	signatureSet := make([]*protoutil.SignedData, 0, len(endorsements))
	for i, e := range endorsements {
		endorserID, err := deserializer.DeserializeIdentity(e.GetEndorser())
		if err != nil {
			return errors.WithMessagef(err, "endorser %d is not a member of the channel", i)
		}
		if err := endorserID.Validate(); err != nil {
			return errors.WithMessagef(err, "endorser %d identity is not valid", i)
		}
		if err := requirePeerRole(endorserID); err != nil {
			return errors.WithMessagef(err, "endorser %d is not a peer", i)
		}
		signatureSet = append(signatureSet, &protoutil.SignedData{
			Data:      append(append([]byte(nil), payload...), e.GetEndorser()...),
			Identity:  e.GetEndorser(),
			Signature: e.GetSignature(),
		})
	}
	return resources.CheckEndorsementPolicy(channel, shard, signatureSet)
}

// verifyReservation checks a reserve request and extracts the reservation from the
// endorsed payload, so that only writes that peers endorsed, as the chaincode's
// endorsement policy requires, for a proposal the client signed can enter the log
func verifyReservation(acl ACLProvider, resources VerifierResources, req *shardlogpb.ReserveRequest) (*reservation, error) {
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
	endorsements, err := reservationEndorsements(req, resp)
	if err != nil {
		return nil, err
	}
	if err := verifyEndorsements(resources, channel, shard, resp.GetPayload(), endorsements); err != nil {
		return nil, err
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
			spec, err := rwsetutil.SpecReadOf(read)
			if err != nil {
				return nil, errors.WithMessagef(err, "malformed speculative read of %s", read.GetKey())
			}
			if producer := spec.GetProducerTxId(); producer != "" && !parents[producer] {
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
	// Only a speculative simulation may be reserved: a transaction simulated on
	// committed state carries no marker, so committing it records no last writer,
	// and the transactions that read its reserved writes would all abort
	if !speculative.Speculated(txRWSet, shard) || (len(r.writes) > 0 && !speculative.HasMarker(txRWSet)) {
		return nil, errors.New("transaction was not simulated speculatively; submit it unreserved")
	}
	return r, nil
}
