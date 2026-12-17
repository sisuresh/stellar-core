// Copyright 2016 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

#include "SignatureChecker.h"

#include "crypto/KeyUtils.h"
#include "crypto/SHA.h"
#include "crypto/SecretKey.h"
#include "crypto/SignerKey.h"
#include "ledger/ImmutableLedgerView.h"
#include "rust/RustBridge.h"
#include "transactions/SignatureUtils.h"
#include "transactions/TransactionBridge.h"
#include "transactions/TransactionUtils.h"
#include "util/Algorithm.h"
#include "util/GlobalChecks.h"
#include "util/ProtocolVersion.h"
#include "util/XDROperators.h"
#include <Tracy.hpp>

namespace stellar
{
std::atomic<uint64_t> SignatureChecker::gCheckValidOrApplyTxSigCacheHits{0};
std::atomic<uint64_t> SignatureChecker::gCheckValidOrApplyTxSigCacheLookups{0};

SignatureChecker::SignatureChecker(
    uint32_t protocolVersion, Hash const& contentsHash,
    xdr::xvector<DecoratedSignature, 20> const& signatures,
    bool isOverlayValidation)
    : mProtocolVersion{protocolVersion}
    , mContentsHash{contentsHash}
    , mLegacySignatures{&signatures}
    , mEnforceVerifyBudget{
          isOverlayValidation ||
          protocolVersionStartsFrom(protocolVersion,
                                    TX_ED25519_VERIFY_BUDGET_PROTOCOL_VERSION)}
{
    mUsedSignatures.resize(signatures.size());
}

#ifdef CAP_0091_KEYED_SIGNATURES
SignatureChecker::SignatureChecker(
    uint32_t protocolVersion, Hash const& contentsHash,
    xdr::xvector<TransactionSignature, 20> const& signatures,
    bool isOverlayValidation)
    : mProtocolVersion{protocolVersion}
    , mContentsHash{contentsHash}
    , mV2Signatures{&signatures}
    , mEnforceVerifyBudget{
          isOverlayValidation ||
          protocolVersionStartsFrom(protocolVersion,
                                    TX_ED25519_VERIFY_BUDGET_PROTOCOL_VERSION)}
{
    mUsedSignatures.resize(signatures.size());
    mKeyedResults.resize(signatures.size(), KeyedResult::UNKNOWN);
}

static bool
isV2SignatureEnvelope(TransactionEnvelope const& envelope)
{
    return envelope.type() == ENVELOPE_TYPE_TX_V2 ||
           envelope.type() == ENVELOPE_TYPE_TX_FEE_BUMP_V2;
}
#endif

SignatureChecker::SignatureChecker(uint32_t protocolVersion,
                                   Hash const& contentsHash,
                                   TransactionEnvelope const& envelope,
                                   bool isOverlayValidation)
    : mProtocolVersion{protocolVersion}
    , mContentsHash{contentsHash}
    , mEnforceVerifyBudget{
          isOverlayValidation ||
          protocolVersionStartsFrom(protocolVersion,
                                    TX_ED25519_VERIFY_BUDGET_PROTOCOL_VERSION)}
{
#ifdef CAP_0091_KEYED_SIGNATURES
    if (isV2SignatureEnvelope(envelope))
    {
        mV2Signatures = &txbridge::getSignaturesV2(envelope);
        mKeyedResults.resize(mV2Signatures->size(), KeyedResult::UNKNOWN);
    }
    else
#endif
    {
        mLegacySignatures = &txbridge::getSignatures(envelope);
    }
    mUsedSignatures.resize(numSignatures());
}

SignatureChecker::CheckScope::CheckScope(SignatureChecker& checker,
                                         uint32_t checkIndex,
                                         AbstractLedgerView const& ledgerView,
                                         Hash const& networkID)
    : mChecker(checker)
{
    releaseAssert(!mChecker.mLedgerView);
    mChecker.mCheckIndex = checkIndex;
    mChecker.mLedgerView = &ledgerView;
    mChecker.mNetworkID = &networkID;
}

SignatureChecker::CheckScope::~CheckScope()
{
    mChecker.mLedgerView = nullptr;
    mChecker.mNetworkID = nullptr;
}

void
SignatureChecker::skipMlDsaSignatures()
{
    mSkipMlDsaSignatures = true;
}

size_t
SignatureChecker::numSignatures() const
{
#ifdef CAP_0091_KEYED_SIGNATURES
    return mLegacySignatures ? mLegacySignatures->size()
                             : mV2Signatures->size();
#else
    return mLegacySignatures->size();
#endif
}

#ifdef CAP_0091_KEYED_SIGNATURES
bool
SignatureChecker::verifyKeyed(size_t i)
{
    auto& result = mKeyedResults.at(i);
    if (result != KeyedResult::UNKNOWN)
    {
        return result == KeyedResult::VALID;
    }
    if (isOverVerificationBudget())
    {
        // Not memoized: the budget is never replenished, so this stays false.
        return false;
    }
    releaseAssert(mNetworkID);
    auto const& keyed = (*mV2Signatures)[i].ed25519();
    PublicKey pubKey;
    pubKey.ed25519() = keyed.ed25519;
    Signature sig(keyed.signature.begin(), keyed.signature.end());
    auto msg = scopedTxSignatureHash(*mNetworkID, mContentsHash, keyed.scope);
    auto res = PubKeyUtils::verifySig(pubKey, sig, msg);
    // The signature has a fixed size, so a lookup always happens and this
    // counts exactly once against the budget, hit or miss.
    updateTxSigCacheMetrics(res.cacheResult);
    result = res.valid ? KeyedResult::VALID : KeyedResult::INVALID;
    return res.valid;
}
#endif

#ifdef CAP_0092_ML_DSA_SIGNATURES
// TODO(CAP-0092): fees and caching. ML-DSA verification has no
// per-transaction budget and no verification cache yet, and its cost is not
// reflected in fees. Both are open in the CAP.
bool
SignatureChecker::verifyMlDsa(size_t i, AccountID const& accountID)
{
    auto& result = mKeyedResults.at(i);
    if (result != KeyedResult::UNKNOWN)
    {
        return result == KeyedResult::VALID;
    }
    releaseAssert(mLedgerView && mNetworkID);
    auto const& sig = (*mV2Signatures)[i].mlDsa65();
    auto it = mSignerPublicKeys.find(sig.keyID);
    if (it == mSignerPublicKeys.end())
    {
        ++mSignerPublicKeyLoads;
        if (auto entry =
                mLedgerView->load(signerPublicKeyKey(accountID, sig.keyID)))
        {
            it = mSignerPublicKeys
                     .emplace(sig.keyID,
                              entry.current().data.signerPublicKey().publicKey)
                     .first;
        }
    }
    bool valid = false;
    // The length check guards the fixed-size read on the Rust side.
    if (it != mSignerPublicKeys.end() &&
        it->second.type() == SIGNER_PUBLIC_KEY_ML_DSA_65 &&
        isSignerPublicKeyValid(it->second))
    {
        ++mMlDsaVerifications;
        auto msg = scopedTxSignatureHash(*mNetworkID, mContentsHash, sig.scope);
        valid = rust_bridge::verify_ml_dsa_65_signature(
            it->second.mlDsa65().data(), sig.signature.data(), msg.data(),
            msg.size());
    }
    result = valid ? KeyedResult::VALID : KeyedResult::INVALID;
    return valid;
}
#endif

bool
SignatureChecker::isOverVerificationBudget() const
{
    return mEnforceVerifyBudget &&
           mTxEd25519Verifications >= TX_ED25519_VERIFY_BUDGET;
}

bool
SignatureChecker::checkSignature(std::vector<Signer> const& signersV,
                                 int neededWeight, AccountID const* accountID)
{
#ifdef FUZZING_BUILD_MODE_UNSAFE_FOR_PRODUCTION
    return true;
#endif // FUZZING_BUILD_MODE_UNSAFE_FOR_PRODUCTION

    if (protocolVersionEquals(mProtocolVersion, ProtocolVersion::V_7))
    {
        return true;
    }

    auto signers =
        split(signersV, [](Signer const& s) { return s.key.type(); });

    // calculate the weight of the signatures
    int totalWeight = 0;

    // compare all available SIGNER_KEY_TYPE_PRE_AUTH_TX with current
    // transaction hash
    // current transaction hash is not stored in getEnvelope().signatures - it
    // is
    // computed with getContentsHash() method
    for (auto const& signerKey : signers[SIGNER_KEY_TYPE_PRE_AUTH_TX])
    {
        if (signerKey.key.preAuthTx() == mContentsHash)
        {
            auto w = signerKey.weight;
            if (protocolVersionStartsFrom(mProtocolVersion,
                                          ProtocolVersion::V_10) &&
                w > UINT8_MAX)
            {
                w = UINT8_MAX;
            }
            totalWeight += w;
            if (totalWeight >= neededWeight)
                return true;
        }
    }

    // Returns the legacy signature at index i, or nullptr if it is not a
    // legacy signature.
    auto legacyAt = [&](size_t i) -> DecoratedSignature const* {
#ifdef CAP_0091_KEYED_SIGNATURES
        if (mV2Signatures)
        {
            auto const& sig = (*mV2Signatures)[i];
            return sig.type() == TX_SIGNATURE_LEGACY ? &sig.legacy() : nullptr;
        }
#endif
        return &(*mLegacySignatures)[i];
    };

    using VerifyT = std::function<bool(size_t, Signer const&)>;
    auto verifyAll = [&](std::vector<Signer>& signers, VerifyT verify) {
        for (size_t i = 0; i < numSignatures(); i++)
        {
            for (auto it = signers.begin(); it != signers.end(); ++it)
            {
                auto& signerKey = *it;
                if (verify(i, signerKey))
                {
                    mUsedSignatures[i] = true;
                    auto w = signerKey.weight;
                    if (protocolVersionStartsFrom(mProtocolVersion,
                                                  ProtocolVersion::V_10) &&
                        w > UINT8_MAX)
                    {
                        w = UINT8_MAX;
                    }
                    totalWeight += w;
                    if (totalWeight >= neededWeight)
                        return true;

                    signers.erase(it);
                    break;
                }
            }
        }

        return false;
    };

#ifdef CAP_0091_KEYED_SIGNATURES
    auto inScope = [&](SignatureScope const& scope) {
        return mLedgerView && isScopeBitSet(scope, mCheckIndex);
    };
#endif
#ifdef CAP_0092_ML_DSA_SIGNATURES
    auto verifyMlDsaSigners = [&] {
        if (!mV2Signatures || !mLedgerView || mSkipMlDsaSignatures ||
            !accountID)
        {
            return false;
        }
        return verifyAll(signers[SIGNER_KEY_TYPE_PUBLIC_KEY_HASH],
                         [&](size_t i, Signer const& signerKey) {
                             auto const& sig = (*mV2Signatures)[i];
                             if (sig.type() != TX_SIGNATURE_ML_DSA_65)
                             {
                                 return false;
                             }
                             auto const& mlDsa = sig.mlDsa65();
                             auto const& hash = signerKey.key.publicKeyHash();
                             return inScope(mlDsa.scope) &&
                                    hash.type == SIGNER_PUBLIC_KEY_ML_DSA_65 &&
                                    mlDsa.keyID == hash.keyID &&
                                    verifyMlDsa(i, *accountID);
                         });
    };
#endif

    auto verified = verifyAll(signers[SIGNER_KEY_TYPE_HASH_X],
                              [&](size_t i, Signer const& signerKey) {
                                  auto const* sig = legacyAt(i);
                                  return sig && SignatureUtils::verifyHashX(
                                                    *sig, signerKey.key);
                              });
    if (verified)
    {
        return true;
    }

    verified = verifyAll(signers[SIGNER_KEY_TYPE_ED25519],
                         [&](size_t i, Signer const& signerKey) {
                             auto const* sig = legacyAt(i);
                             if (!sig || isOverVerificationBudget())
                             {
                                 return false;
                             }
                             auto [valid, cacheLookupRes] =
                                 SignatureUtils::verify(*sig, signerKey.key,
                                                        mContentsHash);
                             updateTxSigCacheMetrics(cacheLookupRes);
                             return valid;
                         });
    if (verified)
    {
        return true;
    }

#ifdef CAP_0091_KEYED_SIGNATURES
    // Keyed signatures are tried after legacy ones, and only for signers that
    // have not contributed yet (verifyAll removes those).
    if (mV2Signatures && mLedgerView)
    {
        verified =
            verifyAll(signers[SIGNER_KEY_TYPE_ED25519],
                      [&](size_t i, Signer const& signerKey) {
                          auto const& v2 = (*mV2Signatures)[i];
                          if (v2.type() != TX_SIGNATURE_ED25519)
                          {
                              return false;
                          }
                          auto const& keyed = v2.ed25519();
                          return inScope(keyed.scope) &&
                                 keyed.ed25519 == signerKey.key.ed25519() &&
                                 verifyKeyed(i);
                      });
        if (verified)
        {
            return true;
        }
    }
#endif
    if (isOverVerificationBudget())
    {
#ifdef CAP_0092_ML_DSA_SIGNATURES
        return verifyMlDsaSigners();
#else
        return false;
#endif
    }

    verified = verifyAll(signers[SIGNER_KEY_TYPE_ED25519_SIGNED_PAYLOAD],
                         [&](size_t i, Signer const& signerKey) {
                             auto const* sig = legacyAt(i);
                             if (!sig || isOverVerificationBudget())
                             {
                                 return false;
                             }
                             auto [valid, cacheLookupRes] =
                                 SignatureUtils::verifyEd25519SignedPayload(
                                     *sig, signerKey.key);
                             updateTxSigCacheMetrics(cacheLookupRes);
                             return valid;
                         });
    if (verified)
    {
        return true;
    }

#ifdef CAP_0092_ML_DSA_SIGNATURES
    return verifyMlDsaSigners();
#else
    return false;
#endif
}

bool
SignatureChecker::checkAllSignaturesUsed() const
{
#ifdef FUZZING_BUILD_MODE_UNSAFE_FOR_PRODUCTION
    return true;
#endif // FUZZING_BUILD_MODE_UNSAFE_FOR_PRODUCTION

    if (protocolVersionEquals(mProtocolVersion, ProtocolVersion::V_7))
    {
        return true;
    }

    for (auto sigb : mUsedSignatures)
    {
        if (!sigb)
        {
            return false;
        }
    }
    return true;
}

std::pair<uint64_t, uint64_t>
SignatureChecker::flushTxSigCacheCounts()
{
    return std::make_pair(
        gCheckValidOrApplyTxSigCacheHits.exchange(0, std::memory_order_relaxed),
        gCheckValidOrApplyTxSigCacheLookups.exchange(
            0, std::memory_order_relaxed));
}

void
SignatureChecker::disableCacheMetricsTracking()
{
    mTrackCacheMetrics = false;
}

void
SignatureChecker::updateTxSigCacheMetrics(
    PubKeyUtils::VerifySigCacheLookupResult cacheLookupRes)
{
    if (cacheLookupRes != PubKeyUtils::VerifySigCacheLookupResult::NO_LOOKUP)
    {
        ++mTxEd25519Verifications;
    }

    if (!mTrackCacheMetrics)
    {
        return;
    }

    if (cacheLookupRes != PubKeyUtils::VerifySigCacheLookupResult::NO_LOOKUP)
    {
        gCheckValidOrApplyTxSigCacheLookups.fetch_add(
            1, std::memory_order_relaxed);
    }

    if (cacheLookupRes == PubKeyUtils::VerifySigCacheLookupResult::HIT)
    {
        gCheckValidOrApplyTxSigCacheHits.fetch_add(1,
                                                   std::memory_order_relaxed);
    }
}
};
