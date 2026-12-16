// Copyright 2020 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

#pragma once

#include "xdr/Stellar-transaction.h"
#include <memory>

namespace stellar
{
class TransactionFrame;
typedef std::shared_ptr<TransactionFrame> TransactionFramePtr;

#ifdef BUILD_TESTS
class TransactionTestFrame;
typedef std::shared_ptr<TransactionTestFrame> TransactionTestFramePtr;
#endif

namespace txbridge
{

TransactionEnvelope convertForV13(TransactionEnvelope const& input);

xdr::xvector<DecoratedSignature, 20> const&
getSignatures(TransactionEnvelope const& env);
xdr::xvector<DecoratedSignature, 20>& getSignatures(TransactionEnvelope& env);
// The FeeBumpTransaction of a (V1 or V2) fee bump envelope.
FeeBumpTransaction const& getFeeBumpTx(TransactionEnvelope const& env);
FeeBumpTransaction& getFeeBumpTx(TransactionEnvelope& env);

#ifdef CAP_0091_KEYED_SIGNATURES
// Signatures of ENVELOPE_TYPE_TX_V2 / ENVELOPE_TYPE_TX_FEE_BUMP_V2 envelopes.
xdr::xvector<TransactionSignature, 20> const&
getSignaturesV2(TransactionEnvelope const& env);
xdr::xvector<TransactionSignature, 20>&
getSignaturesV2(TransactionEnvelope& env);
#endif
xdr::xvector<DecoratedSignature, 20>&
getSignaturesInner(TransactionEnvelope& env);
xdr::xvector<Operation, MAX_OPS_PER_TX>&
getOperations(TransactionEnvelope& env);
// For fee bumps, these are the operations of the inner transaction.
xdr::xvector<Operation, MAX_OPS_PER_TX> const&
getOperations(TransactionEnvelope const& env);
// True for ENVELOPE_TYPE_TX_FEE_BUMP and ENVELOPE_TYPE_TX_FEE_BUMP_V2.
bool isFeeBump(TransactionEnvelope const& env);

#ifdef BUILD_TESTS
xdr::xvector<DecoratedSignature, 20>& getSignatures(TransactionTestFramePtr tx);

void setSeqNum(TransactionTestFramePtr tx, int64_t seq);

void setFullFee(TransactionTestFramePtr tx, uint32_t fee);

// only works on Soroban tx
void setSorobanFees(TransactionTestFramePtr tx, uint32_t totalFee,
                    int64 resourceFee);

void setMemo(TransactionTestFramePtr tx, Memo memo);

void setMinTime(TransactionTestFramePtr tx, TimePoint minTime);

void setMaxTime(std::shared_ptr<TransactionTestFrame const> tx,
                TimePoint maxTime);
#endif
}
}
