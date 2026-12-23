// Copyright 2016 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

#pragma once

#include "crypto/SecretKey.h"
#include "xdr/Stellar-ledger-entries.h"
#include "xdr/Stellar-transaction.h"
#include "xdr/Stellar-types.h"

#include <atomic>
#include <optional>
#include <set>
#include <stdint.h>
#include <vector>

namespace stellar
{
class SignatureChecker
{
  public:
    // Construct a checker for validating `signatures` over `contentsHash`.
    explicit SignatureChecker(
        uint32_t protocolVersion, Hash const& contentsHash,
        xdr::xvector<DecoratedSignature, 20> const& signatures,
        bool isOverlayValidation = false);
#ifdef CAP_0091_KEYED_SIGNATURES
    // Same, but for V2 envelopes: each signature is either an Ed25519 signature
    // naming the full public key of its signer (verified at most once per
    // checker) or the preimage of a HashX signer. Signed-payload signers cannot
    // be satisfied.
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
#ifdef BUILD_TESTS
    virtual bool checkSignature(std::vector<Signer> const& signersV,
                                int32_t neededWeight);
    virtual bool checkAllSignaturesUsed() const;
    virtual ~SignatureChecker() = default;

    // Do not record signature cache metrics for this instance. This should be
    // called for any signature validation that is not part of the checkValid or
    // apply flow.
    virtual void disableCacheMetricsTracking();
#else
    bool checkSignature(std::vector<Signer> const& signersV,
                        int32_t neededWeight);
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

  private:
    uint32_t mProtocolVersion;
    Hash const& mContentsHash;
    // Exactly one of these is non-null. The pointed-to vectors are owned by the
    // envelope and must outlive the checker.
    xdr::xvector<DecoratedSignature, 20> const* mDecoratedSignatures{nullptr};
#ifdef CAP_0091_KEYED_SIGNATURES
    xdr::xvector<TransactionSignature, 20> const* mV2Signatures{nullptr};
#endif
    bool mTrackCacheMetrics{true};

    // Whether this checker enforces TX_ED25519_VERIFY_BUDGET.
    bool const mEnforceVerifyBudget;

    std::vector<bool> mUsedSignatures;

    size_t numSignatures() const;
#ifdef CAP_0091_KEYED_SIGNATURES
    // Memoized verification result of each keyed (TX_SIGNATURE_ED25519)
    // signature, indexed like the signature vector.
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

    // Memoized SHA-256 of each TX_SIGNATURE_HASH_X preimage, indexed like the
    // signature vector.
    std::vector<std::optional<Hash>> mPreimageHashes;
    Hash const& getPreimageHash(size_t i);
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
    checkSignature(std::vector<Signer> const&, int32_t) override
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
