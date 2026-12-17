// Copyright 2016 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

#pragma once

#include "crypto/SecretKey.h"
#include "xdr/Stellar-ledger-entries.h"
#include "xdr/Stellar-transaction.h"
#include "xdr/Stellar-types.h"

#include <atomic>
#include <map>
#include <set>
#include <stdint.h>
#include <vector>

namespace stellar
{
class AbstractLedgerView;

class SignatureChecker
{
  public:
    // Marks the checkSignature calls made during its lifetime as authorization
    // check `checkIndex` (0 for the transaction or fee source, i + 1 for
    // operation i) against `ledgerView`. Scoped signatures (keyed Ed25519 and
    // ML-DSA) are only considered inside one.
    class CheckScope
    {
        SignatureChecker& mChecker;

      public:
        CheckScope(SignatureChecker& checker, uint32_t checkIndex,
                   AbstractLedgerView const& ledgerView, Hash const& networkID);
        ~CheckScope();
    };
    // Never consider ML-DSA signatures. For passes whose results are
    // discarded.
    void skipMlDsaSignatures();

    // Construct a checker for validating `signatures` over `contentsHash`.
    explicit SignatureChecker(
        uint32_t protocolVersion, Hash const& contentsHash,
        xdr::xvector<DecoratedSignature, 20> const& signatures,
        bool isOverlayValidation = false);
#ifdef CAP_0091_KEYED_SIGNATURES
    // Same, but for V2 envelopes: each signature is either a legacy
    // DecoratedSignature (matched by hint) or an Ed25519 signature naming the
    // full public key of its signer (verified at most once per checker).
    explicit SignatureChecker(
        uint32_t protocolVersion, Hash const& contentsHash,
        xdr::xvector<TransactionSignature, 20> const& signatures,
        bool isOverlayValidation = false);
#endif
    // Picks the signature vector (of the tx, or the fee bump) that belongs to
    // `envelope`.
    explicit SignatureChecker(uint32_t protocolVersion,
                              Hash const& contentsHash,
                              TransactionEnvelope const& envelope,
                              bool isOverlayValidation = false);
    // `accountID` owns `signersV`; without it, SIGNER_KEY_TYPE_PUBLIC_KEY_HASH
    // signers are not considered.
#ifdef BUILD_TESTS
    virtual bool checkSignature(std::vector<Signer> const& signersV,
                                int32_t neededWeight,
                                AccountID const* accountID = nullptr);
    virtual bool checkAllSignaturesUsed() const;
    virtual ~SignatureChecker() = default;

    // Do not record signature cache metrics for this instance. This should be
    // called for any signature validation that is not part of the checkValid or
    // apply flow.
    virtual void disableCacheMetricsTracking();
#else
    bool checkSignature(std::vector<Signer> const& signersV,
                        int32_t neededWeight,
                        AccountID const* accountID = nullptr);
    bool checkAllSignaturesUsed() const;

    // Do not record signature cache metrics for this instance. This should be
    // called for background transaction signature checking.
    void disableCacheMetricsTracking();
#endif // BUILD_TESTS

    // Maximum number of ed25519 signature verifications a single
    // SignatureChecker will perform. Enforced during overlay validation at all
    // protocol versions, and on all validation and apply paths starting from
    // TX_ED25519_VERIFY_BUDGET_PROTOCOL_VERSION.
    static constexpr uint32_t TX_ED25519_VERIFY_BUDGET = 1000;

    // Reset and return the counts of signature checks performed as part of
    // transaction `checkValid` or apply flow. The first element of the pair is
    // the number of cache hits, and the second element is the total number of
    // cache lookups performed.
    static std::pair<uint64_t, uint64_t> flushTxSigCacheCounts();

#if defined(CAP_0092_ML_DSA_SIGNATURES) && defined(BUILD_TESTS)
    uint32_t
    getMlDsaVerificationsForTesting() const
    {
        return mMlDsaVerifications;
    }
    uint32_t
    getSignerPublicKeyLoadsForTesting() const
    {
        return mSignerPublicKeyLoads;
    }
#endif

  private:
    uint32_t mProtocolVersion;
    Hash const& mContentsHash;
    // Exactly one of these is non-null. The pointed-to vectors are owned by the
    // envelope and must outlive the checker.
    xdr::xvector<DecoratedSignature, 20> const* mLegacySignatures{nullptr};
#ifdef CAP_0091_KEYED_SIGNATURES
    xdr::xvector<TransactionSignature, 20> const* mV2Signatures{nullptr};
#endif
    bool mTrackCacheMetrics{true};

    uint32_t mCheckIndex{0};
    AbstractLedgerView const* mLedgerView{nullptr};
    Hash const* mNetworkID{nullptr};
    bool mSkipMlDsaSignatures{false};

    // Whether this checker enforces TX_ED25519_VERIFY_BUDGET.
    bool const mEnforceVerifyBudget;

    std::vector<bool> mUsedSignatures;

    size_t numSignatures() const;
#ifdef CAP_0091_KEYED_SIGNATURES
    // Memoized verification result of each keyed (TX_SIGNATURE_ED25519) or
    // ML-DSA signature, indexed like the signature vector.
    enum class KeyedResult : uint8_t
    {
        UNKNOWN,
        VALID,
        INVALID
    };
    std::vector<KeyedResult> mKeyedResults;

    // Verifies (at most once) keyed signature `i` and returns whether it is
    // valid. Counts once against the verification budget.
    bool verifyKeyed(size_t i);
#endif
#ifdef CAP_0092_ML_DSA_SIGNATURES
    // Verifies (at most once) ML-DSA signature `i` against the key entry of
    // `accountID` in the current check's ledger view. Not counted against the
    // budget.
    bool verifyMlDsa(size_t i, AccountID const& accountID);
    // Keys read so far, by key ID.
    std::map<Hash, SignerPublicKey> mSignerPublicKeys;
    uint32_t mMlDsaVerifications{0};
    uint32_t mSignerPublicKeyLoads{0};
#endif

    // Number of ed25519 verifications performed by this checker
    uint32_t mTxEd25519Verifications{0};

    bool isOverVerificationBudget() const;

    // Static fields for tracking signature verification cache performance
    // during the `checkValid` or apply flow
    static std::atomic<uint64_t> gCheckValidOrApplyTxSigCacheHits;
    static std::atomic<uint64_t> gCheckValidOrApplyTxSigCacheLookups;

    // Given the result of a signature cache lookup, update the static metrics
    // counters if and only if this SignatureChecker is being used in the
    // `checkValid` or apply flow.
    void updateTxSigCacheMetrics(
        PubKeyUtils::VerifySigCacheLookupResult cacheLookupRes);
};

#ifdef BUILD_TESTS
class AlwaysValidSignatureChecker : public SignatureChecker
{
  public:
    AlwaysValidSignatureChecker(
        uint32_t protocolVersion, Hash const& contentsHash,
        xdr::xvector<DecoratedSignature, 20> const& signatures,
        bool isOverlayValidation = false)
        : SignatureChecker(protocolVersion, contentsHash, signatures,
                           isOverlayValidation)
    {
    }
    AlwaysValidSignatureChecker(uint32_t protocolVersion,
                                Hash const& contentsHash,
                                TransactionEnvelope const& envelope,
                                bool isOverlayValidation = false)
        : SignatureChecker(protocolVersion, contentsHash, envelope,
                           isOverlayValidation)
    {
    }

    bool
    checkSignature(std::vector<Signer> const&, int32_t,
                   AccountID const*) override
    {
        return true;
    }
    bool
    checkAllSignaturesUsed() const override
    {
        return true;
    }

    ~AlwaysValidSignatureChecker() override = default;
};
#endif // BUILD_TESTS
}
