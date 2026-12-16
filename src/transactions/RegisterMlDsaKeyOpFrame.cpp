// Copyright 2026 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

#ifdef CAP_0092_ML_DSA_SIGNATURES

#include "transactions/RegisterMlDsaKeyOpFrame.h"
#include "crypto/SHA.h"
#include "ledger/LedgerTxn.h"
#include "util/ProtocolVersion.h"
#include "util/types.h"
#include <Tracy.hpp>

namespace stellar
{
RegisterMlDsaKeyOpFrame::RegisterMlDsaKeyOpFrame(
    Operation const& op, TransactionFrame const& parentTx)
    : OperationFrame(op, parentTx)
    , mRegisterMlDsaKey(mOperation.body.registerMlDsaKeyOp())
{
}

bool
RegisterMlDsaKeyOpFrame::isOpSupported(LedgerHeader const& header) const
{
    return protocolVersionStartsFrom(header.ledgerVersion,
                                     ML_DSA_PROTOCOL_VERSION);
}

bool
RegisterMlDsaKeyOpFrame::doApply(AppConnector& app, AbstractLedgerTxn& ltx,
                                 OperationResult& res,
                                 OperationMetaBuilder& opMeta) const
{
    ZoneNamedN(applyZone, "RegisterMlDsaKeyOp apply", true);
    LedgerEntry le;
    le.data.type(ML_DSA_KEY);
    auto& key = le.data.mlDsaKey();
    key.publicKey = mRegisterMlDsaKey.publicKey;
    key.keyID = sha256(key.publicKey);
    if (!ltx.loadWithoutRecord(LedgerEntryKey(le)))
    {
        ltx.create(le);
    }
    innerResult(res).code(REGISTER_ML_DSA_KEY_SUCCESS);
    return true;
}

bool
RegisterMlDsaKeyOpFrame::doCheckValid(uint32_t ledgerVersion,
                                      OperationResult& res) const
{
    return true;
}

bool
RegisterMlDsaKeyOpFrame::doesAccessFrozenKey(
    SorobanNetworkConfig const& sorobanConfig) const
{
    return false;
}
}

#endif
