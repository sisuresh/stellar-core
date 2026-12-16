// Copyright 2026 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

#pragma once

#ifdef CAP_0092_ML_DSA_SIGNATURES

#include "transactions/OperationFrame.h"

namespace stellar
{
class RegisterMlDsaKeyOpFrame : public OperationFrame
{
    bool isOpSupported(LedgerHeader const& header) const override;

    RegisterMlDsaKeyResult&
    innerResult(OperationResult& res) const
    {
        return res.tr().registerMlDsaKeyResult();
    }
    RegisterMlDsaKeyOp const& mRegisterMlDsaKey;

  public:
    RegisterMlDsaKeyOpFrame(Operation const& op,
                            TransactionFrame const& parentTx);

    bool doApply(AppConnector& app, AbstractLedgerTxn& ltx,
                 OperationResult& res,
                 OperationMetaBuilder& opMeta) const override;
    bool doCheckValid(uint32_t ledgerVersion,
                      OperationResult& res) const override;

    bool doesAccessFrozenKey(
        SorobanNetworkConfig const& sorobanConfig) const override;

    static RegisterMlDsaKeyResultCode
    getInnerCode(OperationResult const& res)
    {
        return res.tr().registerMlDsaKeyResult().code();
    }
};
}

#endif
