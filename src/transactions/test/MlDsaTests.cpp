// Copyright 2026 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

#ifdef CAP_0092_ML_DSA_SIGNATURES

#include "crypto/Hex.h"
#include "crypto/KeyUtils.h"
#include "crypto/SHA.h"
#include "crypto/SignerKey.h"
#include "ledger/ImmutableLedgerView.h"
#include "ledger/LedgerManager.h"
#include "ledger/LedgerTxn.h"
#include "main/Application.h"
#include "rust/RustBridge.h"
#include "test/Catch2.h"
#include "test/TestAccount.h"
#include "test/TestUtils.h"
#include "test/TxTests.h"
#include "test/test.h"
#include "transactions/SignatureChecker.h"
#include "transactions/SignatureUtils.h"
#include "transactions/SponsorshipUtils.h"
#include "transactions/TransactionFrameBase.h"
#include "transactions/TransactionMeta.h"
#include "transactions/TransactionUtils.h"
#include "transactions/test/SorobanTxTestUtils.h"
#include "util/ProtocolVersion.h"

using namespace stellar;
using namespace stellar::txtest;

namespace
{
struct MlDsaTestKey
{
    std::array<uint8_t, 32> seed;
    SignerPublicKey publicKey;
    Hash keyID;
};

MlDsaTestKey
makeKey(uint8_t seedBase)
{
    MlDsaTestKey key;
    for (size_t i = 0; i < key.seed.size(); ++i)
    {
        key.seed[i] = static_cast<uint8_t>(seedBase + i);
    }
    key.publicKey.type(SIGNER_PUBLIC_KEY_ML_DSA_65);
    key.publicKey.mlDsa65().resize(ML_DSA_65_PUBLIC_KEY_BYTES);
    rust_bridge::ml_dsa_65_public_key_from_seed(key.seed.data(),
                                                key.publicKey.mlDsa65().data());
    key.keyID = getSignerPublicKeyID(key.publicKey);
    return key;
}

SignatureScope
scopeOf(std::vector<uint32_t> const& bits)
{
    SignatureScope scope{};
    for (auto bit : bits)
    {
        scope[bit / 8] |= static_cast<uint8_t>(1 << (bit % 8));
    }
    return scope;
}

TransactionSignature
mlDsaSig(MlDsaTestKey const& key, Hash const& networkID, Hash const& txHash,
         SignatureScope const& scope)
{
    TransactionSignature sig(TX_SIGNATURE_ML_DSA_65);
    auto& s = sig.mlDsa65();
    s.keyID = key.keyID;
    s.scope = scope;
    auto msg = scopedTxSignatureHash(networkID, txHash, scope);
    rust_bridge::ml_dsa_65_sign(key.seed.data(), msg.data(), msg.size(),
                                s.signature.data());
    return sig;
}

TransactionSignature
keyedSig(SecretKey const& sk, Hash const& networkID, Hash const& hash,
         SignatureScope const& scope)
{
    TransactionSignature sig(TX_SIGNATURE_ED25519);
    sig.ed25519().ed25519 = sk.getPublicKey().ed25519();
    sig.ed25519().scope = scope;
    auto raw = sk.sign(scopedTxSignatureHash(networkID, hash, scope));
    std::copy(raw.begin(), raw.end(), sig.ed25519().signature.begin());
    return sig;
}

TransactionSignature
legacySig(SecretKey const& sk, Hash const& hash)
{
    TransactionSignature sig(TX_SIGNATURE_LEGACY);
    sig.legacy() = SignatureUtils::sign(sk, hash);
    return sig;
}

Signer
fullKeySigner(MlDsaTestKey const& key, uint32_t weight = 1)
{
    SignerKey sk(SIGNER_KEY_TYPE_PUBLIC_KEY);
    sk.publicKey() = key.publicKey;
    return Signer{sk, weight};
}

SignerKey
hashSignerKey(MlDsaTestKey const& key)
{
    return toSignerPublicKeyHash(key.publicKey);
}

Signer
hashSigner(MlDsaTestKey const& key, uint32_t weight = 1)
{
    return Signer{hashSignerKey(key), weight};
}

TransactionTestFramePtr
wrapEnvelope(Application& app, TransactionEnvelope const& e)
{
    return TransactionTestFrame::fromTxFrame(
        TransactionFrameBase::makeTransactionFromWire(app.getNetworkID(), e));
}

// Re-wraps the body of the V1 transaction `v1` in a V2 envelope with the given
// signatures.
TransactionTestFramePtr
makeV2Tx(Application& app, TransactionTestFramePtr const& v1,
         std::vector<TransactionSignature> const& sigs)
{
    REQUIRE(v1->getEnvelope().type() == ENVELOPE_TYPE_TX);
    TransactionEnvelope e(ENVELOPE_TYPE_TX_V2);
    e.v2().tx = v1->getEnvelope().v1().tx;
    for (auto const& s : sigs)
    {
        e.v2().signatures.push_back(s);
    }
    return wrapEnvelope(app, e);
}

FeeBumpTransaction
makeFeeBumpTx(TestAccount& feeSource, TransactionEnvelope const& inner)
{
    FeeBumpTransaction fb;
    fb.feeSource = toMuxedAccount(feeSource);
    fb.fee = 10000;
    if (inner.type() == ENVELOPE_TYPE_TX_V2)
    {
        fb.innerTx.type(ENVELOPE_TYPE_TX_V2);
        fb.innerTx.v2() = inner.v2();
    }
    else
    {
        fb.innerTx.type(ENVELOPE_TYPE_TX);
        fb.innerTx.v1() = inner.v1();
    }
    return fb;
}

Hash
feeBumpHash(Application& app, FeeBumpTransaction const& fb)
{
    return sha256(
        xdr::xdr_to_opaque(app.getNetworkID(), ENVELOPE_TYPE_TX_FEE_BUMP, fb));
}

TransactionTestFramePtr
makeFeeBumpV2(Application& app, FeeBumpTransaction const& fb,
              std::vector<TransactionSignature> const& sigs)
{
    TransactionEnvelope e(ENVELOPE_TYPE_TX_FEE_BUMP_V2);
    e.feeBumpV2().tx = fb;
    for (auto const& s : sigs)
    {
        e.feeBumpV2().signatures.push_back(s);
    }
    return wrapEnvelope(app, e);
}

TransactionTestFramePtr
makeLegacyFeeBump(Application& app, FeeBumpTransaction const& fb,
                  SecretKey const& sk)
{
    TransactionEnvelope e(ENVELOPE_TYPE_TX_FEE_BUMP);
    e.feeBump().tx = fb;
    e.feeBump().signatures.emplace_back(
        SignatureUtils::sign(sk, feeBumpHash(app, fb)));
    return wrapEnvelope(app, e);
}

// Returns txSUCCESS if the tx passes validation, otherwise its error code.
TransactionResultCode
validationCode(Application& app, TransactionTestFramePtr const& tx)
{
    auto lcl = app.getLedgerManager().getLCLView();
    bool ok = tx->checkValidForTesting(app.getAppConnector(), *lcl, 0, 0, 0);
    return ok ? txSUCCESS : tx->getResultCode();
}

// Closes a ledger with `tx` and returns its result.
TransactionResult
applyResult(Application& app, TransactionTestFramePtr const& tx)
{
    auto rs = closeLedger(app, {tx});
    REQUIRE(rs.results.size() == 1);
    return rs.results[0].result;
}

// Runs the apply path for a tx that fails validation (so cannot be put in a
// ledger), against a LedgerTxn that is rolled back.
TransactionResult
directApplyResult(Application& app, TransactionTestFramePtr const& tx)
{
    LedgerTxn ltx(app.getLedgerTxnRoot());
    tx->processFeeSeqNum(ltx, std::nullopt);
    TransactionMetaBuilder meta(true, *tx,
                                ltx.loadHeader().current().ledgerVersion,
                                app.getAppConnector());
    tx->apply(app.getAppConnector(), ltx, meta);
    return tx->getResult();
}

OperationResultCode
opCode(TransactionResult const& res, size_t i)
{
    return res.result.results().at(i).code();
}

SetOptionsResultCode
setOptionsCode(TransactionResult const& res)
{
    return res.result.results().at(0).tr().setOptionsResult().code();
}

RevokeSponsorshipResultCode
revokeCode(TransactionResult const& res, size_t i)
{
    return res.result.results().at(i).tr().revokeSponsorshipResult().code();
}

void
applyOk(Application& app, TransactionTestFramePtr const& tx)
{
    auto res = applyResult(app, tx);
    REQUIRE(res.result.code() == txSUCCESS);
}

bool
keyEntryExists(Application& app, AccountID const& accountID, Hash const& keyID)
{
    return static_cast<bool>(app.getLedgerManager().getLCLView()->load(
        signerPublicKeyKey(accountID, keyID)));
}

std::pair<uint32_t, uint32_t>
sponsorCounts(Application& app, TestAccount& acc)
{
    LedgerTxn ltx(app.getLedgerTxnRoot());
    auto e = stellar::loadAccount(ltx, acc.getPublicKey());
    REQUIRE(e);
    return {getNumSponsoring(e.current()), getNumSponsored(e.current())};
}

std::optional<AccountID>
signerSponsor(Application& app, TestAccount& acc, SignerKey const& key)
{
    LedgerTxn ltx(app.getLedgerTxnRoot());
    auto e = stellar::loadAccount(ltx, acc.getPublicKey());
    auto const& ae = e.current().data.account();
    auto findRes = findSignerByKey(ae.signers.begin(), ae.signers.end(), key);
    REQUIRE(findRes.second);
    if (!hasAccountEntryExtV2(ae))
    {
        return std::nullopt;
    }
    auto const& id = ae.ext.v1().ext.v2().signerSponsoringIDs.at(
        findRes.first - ae.signers.begin());
    return id ? std::make_optional(*id) : std::nullopt;
}

std::optional<uint32_t>
signerWeight(Application& app, TestAccount& acc, SignerKey const& key)
{
    LedgerTxn ltx(app.getLedgerTxnRoot());
    auto e = stellar::loadAccount(ltx, acc.getPublicKey());
    auto const& ae = e.current().data.account();
    auto findRes = findSignerByKey(ae.signers.begin(), ae.signers.end(), key);
    return findRes.second ? std::make_optional(findRes.first->weight)
                          : std::nullopt;
}
} // namespace

TEST_CASE("ML-DSA scoped signature preimage", "[tx][mldsa]")
{
    auto networkID = hexToBin256(
        "cee0302d59844d32bdca915c8203dd44b33fbb7edc19051ea37abedf28ecd472");
    REQUIRE(networkID == sha256("Test SDF Network ; September 2015"));
    Hash txHash;
    for (uint8_t i = 0; i < 32; ++i)
    {
        txHash[i] = i;
    }

    auto scope = scopeOf({0, 7, 8, 100});
    REQUIRE(binToHex(scope) == "81010000000000000000000010000000");

    HashIDPreimage preimage(ENVELOPE_TYPE_SCOPED_TX_SIGNATURE);
    preimage.scopedTxSignature().networkID = networkID;
    preimage.scopedTxSignature().txHash = txHash;
    preimage.scopedTxSignature().scope = scope;
    REQUIRE(binToHex(xdr::xdr_to_opaque(preimage)) ==
            "0000000d" + binToHex(networkID) + binToHex(txHash) +
                binToHex(scope));

    REQUIRE(binToHex(scopedTxSignatureHash(networkID, txHash, scope)) ==
            "2e8c768c0e0bf53d3237a2892dd085453eb2ffdc54339593ebf236883fcd2516");
    REQUIRE(binToHex(scopedTxSignatureHash(networkID, txHash, scopeOf({0}))) ==
            "b7946619e206a60e080bcb3ab5c265bab9b46e34f4baf656f5f340adcbfbe443");
    REQUIRE(
        binToHex(scopedTxSignatureHash(networkID, txHash, scopeOf({0, 1}))) ==
        "5e1923b540117ece9cdd8c2cbb6882f509dc5134f441b6d90c9bcac3be1d4376");

    REQUIRE(isScopeBitSet(scope, 0));
    REQUIRE(isScopeBitSet(scope, 100));
    REQUIRE(!isScopeBitSet(scope, 1));
    REQUIRE(!isScopeBitSet(scope, 128));
}

TEST_CASE("ML-DSA-65 key and verification", "[tx][mldsa]")
{
    auto key = makeKey(0);
    REQUIRE(key.publicKey.mlDsa65().size() == 1952);
    // keyID = SHA-256 of the XDR of the SignerPublicKey: type, length, key.
    std::vector<uint8_t> preimage{0, 0, 0, 0, 0, 0, 0x07, 0xa0};
    preimage.insert(preimage.end(), key.publicKey.mlDsa65().begin(),
                    key.publicKey.mlDsa65().end());
    REQUIRE(key.keyID == sha256(preimage));
    // Seed 00 01 .. 1f.
    REQUIRE(binToHex(key.keyID) ==
            "1e6448a0cbf3738756b3b7b8ff9fd16f0606e5c9aed997db7a59ef308c002da1");
    auto hashKey = hashSignerKey(key);
    REQUIRE(hashKey.publicKeyHash().type == SIGNER_PUBLIC_KEY_ML_DSA_65);
    REQUIRE(hashKey.publicKeyHash().keyID == key.keyID);

    Hash msg = sha256("message");
    TransactionSignature sig = mlDsaSig(key, msg, msg, scopeOf({0}));
    auto signedMsg = scopedTxSignatureHash(msg, msg, scopeOf({0}));
    auto const& s = sig.mlDsa65().signature;
    REQUIRE(rust_bridge::verify_ml_dsa_65_signature(
        key.publicKey.mlDsa65().data(), s.data(), signedMsg.data(),
        signedMsg.size()));

    auto bad = s;
    bad[100] ^= 1;
    REQUIRE(!rust_bridge::verify_ml_dsa_65_signature(
        key.publicKey.mlDsa65().data(), bad.data(), signedMsg.data(),
        signedMsg.size()));
    REQUIRE(!rust_bridge::verify_ml_dsa_65_signature(
        makeKey(1).publicKey.mlDsa65().data(), s.data(), signedMsg.data(),
        signedMsg.size()));
}

TEST_CASE_VERSIONS("ML-DSA signers and signatures", "[tx][mldsa]")
{
    Config cfg = getTestConfig();
    cfg.TESTING_UPGRADE_MAX_TX_SET_SIZE = 1000;
    VirtualClock clock;
    auto app = createTestApplication(clock, cfg);
    auto root = app->getRoot();
    auto const& networkID = app->getNetworkID();
    auto& lm = app->getLedgerManager();
    int64_t const reserve = lm.getLastReserve();
    int64_t const fee = lm.getLastTxFee();
    int64_t const amount = reserve * 100;
    auto key = makeKey(0);

    auto const mlDsaVersion = static_cast<uint32_t>(ML_DSA_PROTOCOL_VERSION);
    for_versions(mlDsaVersion - 1, mlDsaVersion - 1, *app, [&] {
        auto a1 = root->create("a1", amount);

        SECTION("ML-DSA signers are rejected")
        {
            for (auto const& signer : {fullKeySigner(key), hashSigner(key)})
            {
                auto tx = a1.tx({setOptions(setSigner(signer))});
                REQUIRE(validationCode(*app, tx) != txSUCCESS);
                auto res = directApplyResult(*app, tx);
                REQUIRE(res.result.code() == txFAILED);
                REQUIRE(setOptionsCode(res) == SET_OPTIONS_BAD_SIGNER);
            }
        }
        SECTION("ML-DSA signature is not supported")
        {
            auto v1 = a1.tx({payment(*root, 100)});
            auto v2 = makeV2Tx(*app, v1,
                               {mlDsaSig(key, networkID, v1->getContentsHash(),
                                         scopeOf({0, 1}))});
            REQUIRE(validationCode(*app, v2) == txNOT_SUPPORTED);
            REQUIRE(directApplyResult(*app, v2).result.code() ==
                    txNOT_SUPPORTED);
        }
    });

    for_versions_from(mlDsaVersion, *app, [&] {
        auto a1 = root->create("a1", amount);
        auto a2 = root->create("a2", amount);
        auto const a1ID = a1.getPublicKey();
        auto const a2ID = a2.getPublicKey();

        // Makes `k` the only signer of `acc`.
        auto makeMlDsaOnly = [&](TestAccount& acc, MlDsaTestKey const& k) {
            acc.setOptions(setSigner(fullKeySigner(k)) | setMasterWeight(0));
        };

        SECTION("add by full key")
        {
            auto subEntries = a1.getNumSubEntries();
            a1.setOptions(setSigner(fullKeySigner(key, 3)));
            REQUIRE(a1.getNumSubEntries() == subEntries + 10);
            REQUIRE(signerWeight(*app, a1, hashSignerKey(key)) == 3u);
            {
                auto entry =
                    lm.getLCLView()->load(signerPublicKeyKey(a1ID, key.keyID));
                REQUIRE(entry);
                auto const& spk = entry.current().data.signerPublicKey();
                REQUIRE(spk.accountID == a1ID);
                REQUIRE(spk.keyID == key.keyID);
                REQUIRE(spk.publicKey == key.publicKey);
                REQUIRE(entry.current().ext.v() == 0);
            }

            SECTION("adding again changes only the weight")
            {
                a1.setOptions(setSigner(fullKeySigner(key, 5)));
                REQUIRE(a1.getNumSubEntries() == subEntries + 10);
                REQUIRE(signerWeight(*app, a1, hashSignerKey(key)) == 5u);
            }
            SECTION("change weight by hash")
            {
                a1.setOptions(setSigner(hashSigner(key, 7)));
                REQUIRE(a1.getNumSubEntries() == subEntries + 10);
                REQUIRE(signerWeight(*app, a1, hashSignerKey(key)) == 7u);
            }
            SECTION("remove by hash")
            {
                a1.setOptions(setSigner(hashSigner(key, 0)));
                REQUIRE(a1.getNumSubEntries() == subEntries);
                REQUIRE(!signerWeight(*app, a1, hashSignerKey(key)));
                REQUIRE(!keyEntryExists(*app, a1ID, key.keyID));
            }
            SECTION("remove by full key")
            {
                a1.setOptions(setSigner(fullKeySigner(key, 0)));
                REQUIRE(a1.getNumSubEntries() == subEntries);
                REQUIRE(!keyEntryExists(*app, a1ID, key.keyID));
            }
            SECTION("same key on another account has its own entry")
            {
                a2.setOptions(setSigner(fullKeySigner(key)));
                REQUIRE(keyEntryExists(*app, a2ID, key.keyID));
                a1.setOptions(setSigner(hashSigner(key, 0)));
                REQUIRE(!keyEntryExists(*app, a1ID, key.keyID));
                REQUIRE(keyEntryExists(*app, a2ID, key.keyID));
            }
            SECTION("merge deletes the entry")
            {
                a1.merge(*root);
                REQUIRE(!keyEntryExists(*app, a1ID, key.keyID));
            }
            SECTION("merge with another subentry fails")
            {
                DataValue value{1};
                a1.manageData("d", &value);
                auto res = applyResult(*app, a1.tx({accountMerge(*root)}));
                REQUIRE(res.result.code() == txFAILED);
                REQUIRE(
                    res.result.results()[0].tr().accountMergeResult().code() ==
                    ACCOUNT_MERGE_HAS_SUB_ENTRIES);
            }
        }

        SECTION("remove a missing signer is a no-op")
        {
            auto subEntries = a1.getNumSubEntries();
            a1.setOptions(setSigner(hashSigner(key, 0)));
            a1.setOptions(setSigner(fullKeySigner(key, 0)));
            REQUIRE(a1.getNumSubEntries() == subEntries);
        }

        SECTION("hash-form add of a missing signer")
        {
            auto res = applyResult(
                *app, a1.tx({setOptions(setSigner(hashSigner(key)))}));
            REQUIRE(res.result.code() == txFAILED);
            REQUIRE(setOptionsCode(res) == SET_OPTIONS_BAD_SIGNER);
            REQUIRE(!keyEntryExists(*app, a1ID, key.keyID));
        }

        SECTION("wrong key length")
        {
            for (size_t len : {size_t(0), size_t(1951)})
            {
                for (uint32_t weight : {1u, 0u})
                {
                    auto signer = fullKeySigner(key, weight);
                    signer.key.publicKey().mlDsa65().resize(len);
                    auto tx = a1.tx({setOptions(setSigner(signer))});
                    REQUIRE(validationCode(*app, tx) == txFAILED);
                    REQUIRE(setOptionsCode(tx->getResult()) ==
                            SET_OPTIONS_BAD_SIGNER);
                }
            }
        }

        SECTION("low reserve")
        {
            auto minBalance = lm.getLastMinBalance(0);
            auto poor =
                root->create("poor", minBalance + 9 * reserve + 10 * fee);
            auto addKey = poor.tx({setOptions(setSigner(fullKeySigner(key)))});
            auto res = applyResult(*app, addKey);
            REQUIRE(res.result.code() == txFAILED);
            REQUIRE(setOptionsCode(res) == SET_OPTIONS_LOW_RESERVE);

            root->pay(poor, reserve);
            poor.setOptions(setSigner(fullKeySigner(key)));
            REQUIRE(poor.getNumSubEntries() == 10);
        }

        SECTION("too many subentries")
        {
            TempReduceLimitsForTesting limits(10, getMaxOffersToCross());
            DataValue value{1};
            a1.manageData("d", &value);
            auto res = applyResult(
                *app, a1.tx({setOptions(setSigner(fullKeySigner(key)))}));
            REQUIRE(res.result.code() == txFAILED);
            REQUIRE(opCode(res, 0) == opTOO_MANY_SUBENTRIES);

            a1.manageData("d", nullptr);
            a1.setOptions(setSigner(fullKeySigner(key)));
            REQUIRE(a1.getNumSubEntries() == 10);
        }

        auto sponsoredAdd = [&](TestAccount& sponsor, TestAccount& acc,
                                MlDsaTestKey const& k) {
            return transactionFrameFromOps(
                networkID, sponsor,
                {sponsor.op(beginSponsoringFutureReserves(acc)),
                 acc.op(setOptions(setSigner(fullKeySigner(k)))),
                 acc.op(endSponsoringFutureReserves())},
                {acc});
        };

        SECTION("sponsorship")
        {
            auto s1 = root->create("s1", amount);
            auto s2 = root->create("s2", amount);
            auto poor = root->create("poor", lm.getLastMinBalance(0) +
                                                 9 * reserve + 10 * fee);

            SECTION("sponsored add moves 10 units")
            {
                applyOk(*app, sponsoredAdd(s1, a1, key));
                REQUIRE(a1.getNumSubEntries() == 10);
                REQUIRE(sponsorCounts(*app, s1) == std::make_pair(10u, 0u));
                REQUIRE(sponsorCounts(*app, a1) == std::make_pair(0u, 10u));
                REQUIRE(signerSponsor(*app, a1, hashSignerKey(key)) ==
                        std::make_optional<AccountID>(s1.getPublicKey()));

                SECTION("weight change keeps the sponsor")
                {
                    a1.setOptions(setSigner(hashSigner(key, 9)));
                    REQUIRE(signerSponsor(*app, a1, hashSignerKey(key)) ==
                            std::make_optional<AccountID>(s1.getPublicKey()));
                }
                SECTION("removal releases 10 units")
                {
                    a1.setOptions(setSigner(hashSigner(key, 0)));
                    REQUIRE(sponsorCounts(*app, s1) == std::make_pair(0u, 0u));
                    REQUIRE(sponsorCounts(*app, a1) == std::make_pair(0u, 0u));
                    REQUIRE(a1.getNumSubEntries() == 0);
                    REQUIRE(!keyEntryExists(*app, a1ID, key.keyID));
                }
                SECTION("merge releases 10 units")
                {
                    a1.merge(*root);
                    REQUIRE(sponsorCounts(*app, s1) == std::make_pair(0u, 0u));
                    REQUIRE(!keyEntryExists(*app, a1ID, key.keyID));
                }
                SECTION("revoke: remove")
                {
                    applyOk(
                        *app,
                        s1.tx({revokeSponsorship(a1ID, hashSignerKey(key))}));
                    REQUIRE(sponsorCounts(*app, s1) == std::make_pair(0u, 0u));
                    REQUIRE(sponsorCounts(*app, a1) == std::make_pair(0u, 0u));
                    REQUIRE(!signerSponsor(*app, a1, hashSignerKey(key)));
                    REQUIRE(a1.getNumSubEntries() == 10);
                }
                SECTION("revoke: remove with low reserve")
                {
                    applyOk(*app,
                            a1.tx({payment(*root, a1.getAvailableBalance() -
                                                      9 * reserve - fee)}));
                    auto res = applyResult(
                        *app,
                        s1.tx({revokeSponsorship(a1ID, hashSignerKey(key))}));
                    REQUIRE(res.result.code() == txFAILED);
                    REQUIRE(revokeCode(res, 0) ==
                            REVOKE_SPONSORSHIP_LOW_RESERVE);
                }
                SECTION("revoke: transfer")
                {
                    applyOk(
                        *app,
                        transactionFrameFromOps(
                            networkID, s1,
                            {s2.op(beginSponsoringFutureReserves(s1)),
                             s1.op(revokeSponsorship(a1ID, hashSignerKey(key))),
                             s1.op(endSponsoringFutureReserves())},
                            {s2}));
                    REQUIRE(sponsorCounts(*app, s1) == std::make_pair(0u, 0u));
                    REQUIRE(sponsorCounts(*app, s2) == std::make_pair(10u, 0u));
                    REQUIRE(sponsorCounts(*app, a1) == std::make_pair(0u, 10u));
                    REQUIRE(signerSponsor(*app, a1, hashSignerKey(key)) ==
                            std::make_optional<AccountID>(s2.getPublicKey()));
                }
                SECTION("revoke: transfer with low reserve")
                {
                    auto res = applyResult(
                        *app,
                        transactionFrameFromOps(
                            networkID, s1,
                            {poor.op(beginSponsoringFutureReserves(s1)),
                             s1.op(revokeSponsorship(a1ID, hashSignerKey(key))),
                             s1.op(endSponsoringFutureReserves())},
                            {poor}));
                    REQUIRE(res.result.code() == txFAILED);
                    REQUIRE(revokeCode(res, 1) ==
                            REVOKE_SPONSORSHIP_LOW_RESERVE);
                }
            }
            SECTION("revoke: establish")
            {
                a1.setOptions(setSigner(fullKeySigner(key)));
                applyOk(*app,
                        transactionFrameFromOps(
                            networkID, a1,
                            {s1.op(beginSponsoringFutureReserves(a1)),
                             a1.op(revokeSponsorship(a1ID, hashSignerKey(key))),
                             a1.op(endSponsoringFutureReserves())},
                            {s1}));
                REQUIRE(sponsorCounts(*app, s1) == std::make_pair(10u, 0u));
                REQUIRE(sponsorCounts(*app, a1) == std::make_pair(0u, 10u));
                REQUIRE(signerSponsor(*app, a1, hashSignerKey(key)) ==
                        std::make_optional<AccountID>(s1.getPublicKey()));
            }
            SECTION("revoke: establish with low reserve")
            {
                a1.setOptions(setSigner(fullKeySigner(key)));
                auto res = applyResult(
                    *app,
                    transactionFrameFromOps(
                        networkID, a1,
                        {poor.op(beginSponsoringFutureReserves(a1)),
                         a1.op(revokeSponsorship(a1ID, hashSignerKey(key))),
                         a1.op(endSponsoringFutureReserves())},
                        {poor}));
                REQUIRE(res.result.code() == txFAILED);
                REQUIRE(revokeCode(res, 1) == REVOKE_SPONSORSHIP_LOW_RESERVE);
            }
            SECTION("sponsored add with low sponsor reserve")
            {
                auto res = applyResult(*app, sponsoredAdd(poor, a1, key));
                REQUIRE(res.result.code() == txFAILED);
                REQUIRE(
                    res.result.results()[1].tr().setOptionsResult().code() ==
                    SET_OPTIONS_LOW_RESERVE);
            }
            SECTION("revoke with a full key signer is malformed")
            {
                a1.setOptions(setSigner(fullKeySigner(key)));
                auto tx =
                    a1.tx({revokeSponsorship(a1ID, fullKeySigner(key).key)});
                REQUIRE(validationCode(*app, tx) == txFAILED);
                REQUIRE(revokeCode(tx->getResult(), 0) ==
                        REVOKE_SPONSORSHIP_MALFORMED);
            }
        }

        SECTION("acceptance: payment signed only with ML-DSA")
        {
            makeMlDsaOnly(a1, key);
            auto v1 = a1.tx({payment(*root, 100)});
            auto h = v1->getContentsHash();

            SECTION("scope covers all checks")
            {
                auto v2 = makeV2Tx(
                    *app, v1, {mlDsaSig(key, networkID, h, scopeOf({0, 1}))});
                REQUIRE(validationCode(*app, v2) == txSUCCESS);
                auto before = root->getBalance();
                applyOk(*app, v2);
                REQUIRE(root->getBalance() == before + 100);
            }
            SECTION("operation bit missing")
            {
                auto v2 = makeV2Tx(*app, v1,
                                   {mlDsaSig(key, networkID, h, scopeOf({0}))});
                REQUIRE(validationCode(*app, v2) == txFAILED);
                REQUIRE(opCode(v2->getResult(), 0) == opBAD_AUTH);
                auto res = directApplyResult(*app, v2);
                REQUIRE(res.result.code() == txFAILED);
                REQUIRE(opCode(res, 0) == opBAD_AUTH);
            }
            SECTION("transaction bit missing")
            {
                auto v2 = makeV2Tx(*app, v1,
                                   {mlDsaSig(key, networkID, h, scopeOf({1}))});
                REQUIRE(validationCode(*app, v2) == txBAD_AUTH);
            }
            SECTION("scope changed after signing")
            {
                auto sig = mlDsaSig(key, networkID, h, scopeOf({0}));
                sig.mlDsa65().scope = scopeOf({0, 1});
                REQUIRE(validationCode(*app, makeV2Tx(*app, v1, {sig})) ==
                        txBAD_AUTH);
            }
            SECTION("signature over another transaction")
            {
                auto v2 = makeV2Tx(*app, v1,
                                   {mlDsaSig(key, networkID, sha256("other"),
                                             scopeOf({0, 1}))});
                REQUIRE(validationCode(*app, v2) == txBAD_AUTH);
            }
            SECTION("corrupted signature")
            {
                auto sig = mlDsaSig(key, networkID, h, scopeOf({0, 1}));
                sig.mlDsa65().signature[50] ^= 1;
                REQUIRE(validationCode(*app, makeV2Tx(*app, v1, {sig})) ==
                        txBAD_AUTH);
            }
            SECTION("scope validity is checked before anything else")
            {
                auto unknown = makeKey(7);
                // wrong sequence number and a key that is not a signer
                auto bad =
                    a1.tx({payment(*root, 100)}, a1.nextSequenceNumber() + 10);
                auto hb = bad->getContentsHash();
                SECTION("empty scope")
                {
                    REQUIRE(validationCode(*app,
                                           makeV2Tx(*app, v1,
                                                    {mlDsaSig(key, networkID, h,
                                                              scopeOf({}))})) ==
                            txMALFORMED);
                    REQUIRE(validationCode(
                                *app, makeV2Tx(*app, bad,
                                               {mlDsaSig(unknown, networkID, hb,
                                                         scopeOf({}))})) ==
                            txMALFORMED);
                }
                SECTION("bit past the last operation")
                {
                    REQUIRE(
                        validationCode(
                            *app, makeV2Tx(*app, v1,
                                           {mlDsaSig(key, networkID, h,
                                                     scopeOf({0, 1, 2}))})) ==
                        txMALFORMED);
                    REQUIRE(validationCode(
                                *app, makeV2Tx(*app, bad,
                                               {mlDsaSig(unknown, networkID, hb,
                                                         scopeOf({0, 2}))})) ==
                            txMALFORMED);
                    REQUIRE(validationCode(
                                *app, makeV2Tx(*app, v1,
                                               {mlDsaSig(key, networkID, h,
                                                         scopeOf({0, 7}))})) ==
                            txMALFORMED);
                }
                SECTION("malformed scope fails at apply too")
                {
                    auto v2 = makeV2Tx(
                        *app, v1,
                        {mlDsaSig(key, networkID, h, scopeOf({0, 1, 2}))});
                    REQUIRE(directApplyResult(*app, v2).result.code() ==
                            txMALFORMED);
                }
            }
            SECTION("unused ML-DSA signature")
            {
                auto other = makeKey(9);
                auto v2 =
                    makeV2Tx(*app, v1,
                             {mlDsaSig(key, networkID, h, scopeOf({0, 1})),
                              mlDsaSig(other, networkID, h, scopeOf({0, 1}))});
                REQUIRE(validationCode(*app, v2) == txBAD_AUTH_EXTRA);
            }
            SECTION("keyed and legacy signatures do not satisfy ML-DSA signer")
            {
                REQUIRE(validationCode(*app,
                                       makeV2Tx(*app, v1,
                                                {keyedSig(a1, networkID, h,
                                                          scopeOf({0, 1}))})) ==
                        txBAD_AUTH);
                REQUIRE(validationCode(
                            *app, makeV2Tx(*app, v1, {legacySig(a1, h)})) ==
                        txBAD_AUTH);
            }
        }

        SECTION("signer added and used in the same transaction")
        {
            auto v1 = a1.tx({setOptions(setSigner(fullKeySigner(key))),
                             payment(*root, 100)});
            auto h = v1->getContentsHash();
            auto v2 = makeV2Tx(
                *app, v1,
                {legacySig(a1, h), mlDsaSig(key, networkID, h, scopeOf({2}))});
            REQUIRE(validationCode(*app, v2) == txBAD_AUTH_EXTRA);
        }

        SECTION("ML-DSA signature does not satisfy an Ed25519 signer")
        {
            a2.setOptions(setSigner(fullKeySigner(key)));
            auto v1 = a1.tx({payment(*root, 100)});
            auto v2 = makeV2Tx(*app, v1,
                               {mlDsaSig(key, networkID, v1->getContentsHash(),
                                         scopeOf({0, 1}))});
            REQUIRE(validationCode(*app, v2) == txBAD_AUTH);
        }

        SECTION("Ed25519 meets the threshold first")
        {
            a1.setOptions(setSigner(fullKeySigner(key)));
            auto v1 = a1.tx({payment(*root, 100)});
            auto h = v1->getContentsHash();
            auto v2 = makeV2Tx(*app, v1,
                               {keyedSig(a1, networkID, h, scopeOf({0, 1})),
                                mlDsaSig(key, networkID, h, scopeOf({0, 1}))});
            REQUIRE(validationCode(*app, v2) == txBAD_AUTH_EXTRA);
        }

        SECTION("ML-DSA and Ed25519 signers together meet the threshold")
        {
            a1.setOptions(setSigner(fullKeySigner(key)) | setLowThreshold(2) |
                          setMedThreshold(2) | setHighThreshold(2));
            auto v1 = a1.tx({payment(*root, 100)});
            auto h = v1->getContentsHash();
            auto v2 = makeV2Tx(*app, v1,
                               {mlDsaSig(key, networkID, h, scopeOf({0, 1})),
                                keyedSig(a1, networkID, h, scopeOf({0, 1}))});
            REQUIRE(validationCode(*app, v2) == txSUCCESS);
            applyOk(*app, v2);
        }

        SECTION("ML-DSA signer keys as extra signers are malformed")
        {
            a1.setOptions(setSigner(fullKeySigner(key)));
            for (auto const& signerKey :
                 {fullKeySigner(key).key, hashSignerKey(key)})
            {
                PreconditionsV2 cond;
                cond.extraSigners.push_back(signerKey);
                auto tx = transactionFrameFromOps(
                    networkID, a1, {payment(*root, 100)}, {}, cond);
                REQUIRE(validationCode(*app, tx) == txMALFORMED);
            }
        }

        SECTION("acceptance: one key on two accounts")
        {
            makeMlDsaOnly(a1, key);
            makeMlDsaOnly(a2, key);
            auto v1 = a1.tx({payment(*root, 100), a2.op(payment(*root, 100))});
            auto h = v1->getContentsHash();

            SECTION("scoped to the first account only")
            {
                auto v2 = makeV2Tx(
                    *app, v1, {mlDsaSig(key, networkID, h, scopeOf({0, 1}))});
                REQUIRE(validationCode(*app, v2) == txFAILED);
                REQUIRE(opCode(v2->getResult(), 0) == opINNER);
                REQUIRE(opCode(v2->getResult(), 1) == opBAD_AUTH);
                auto res = directApplyResult(*app, v2);
                REQUIRE(res.result.code() == txFAILED);
                REQUIRE(opCode(res, 1) == opBAD_AUTH);
            }
            SECTION("scoped to both accounts")
            {
                auto v2 =
                    makeV2Tx(*app, v1,
                             {mlDsaSig(key, networkID, h, scopeOf({0, 1, 2}))});
                REQUIRE(validationCode(*app, v2) == txSUCCESS);
                applyOk(*app, v2);
            }
        }

        SECTION("scope bits 0, 7, 8 and 100")
        {
            makeMlDsaOnly(a1, key);
            std::vector<Operation> ops(100, payment(*root, 1));
            auto v1 = a1.tx(ops);
            auto h = v1->getContentsHash();
            std::vector<uint32_t> rest;
            for (uint32_t i = 1; i < 100; ++i)
            {
                if (i != 7 && i != 8)
                {
                    rest.push_back(i);
                }
            }
            auto sig1 = mlDsaSig(key, networkID, h, scopeOf({0, 7, 8, 100}));
            auto sig2 = mlDsaSig(key, networkID, h, scopeOf(rest));
            auto v2 = makeV2Tx(*app, v1, {sig1, sig2});
            REQUIRE(validationCode(*app, v2) == txSUCCESS);
            applyOk(*app, v2);

            auto past = makeV2Tx(
                *app, v1,
                {mlDsaSig(key, networkID, h, scopeOf({0, 7, 8, 100, 101})),
                 sig2});
            REQUIRE(validationCode(*app, past) == txMALFORMED);
        }

        SECTION("fee bumps")
        {
            auto feeSource = root->create("feeSource", amount);
            makeMlDsaOnly(feeSource, key);
            auto v1 = a1.tx({payment(*root, 100)});

            SECTION("ML-DSA outer signature")
            {
                SECTION("V1 inner")
                {
                    auto fb = makeFeeBumpTx(feeSource, v1->getEnvelope());
                    auto tx = makeFeeBumpV2(
                        *app, fb,
                        {mlDsaSig(key, networkID, feeBumpHash(*app, fb),
                                  scopeOf({0}))});
                    REQUIRE(validationCode(*app, tx) == txSUCCESS);
                    REQUIRE(applyResult(*app, tx).result.code() ==
                            txFEE_BUMP_INNER_SUCCESS);
                }
                SECTION("V2 inner")
                {
                    auto inner =
                        makeV2Tx(*app, v1,
                                 {keyedSig(a1, networkID, v1->getContentsHash(),
                                           scopeOf({0, 1}))});
                    auto fb = makeFeeBumpTx(feeSource, inner->getEnvelope());
                    auto tx = makeFeeBumpV2(
                        *app, fb,
                        {mlDsaSig(key, networkID, feeBumpHash(*app, fb),
                                  scopeOf({0}))});
                    REQUIRE(validationCode(*app, tx) == txSUCCESS);
                    REQUIRE(applyResult(*app, tx).result.code() ==
                            txFEE_BUMP_INNER_SUCCESS);
                }
                SECTION("bit past check 0")
                {
                    auto fb = makeFeeBumpTx(feeSource, v1->getEnvelope());
                    auto tx = makeFeeBumpV2(
                        *app, fb,
                        {mlDsaSig(key, networkID, feeBumpHash(*app, fb),
                                  scopeOf({0, 1}))});
                    REQUIRE(validationCode(*app, tx) == txMALFORMED);
                }
                SECTION("signed over the inner hash")
                {
                    auto fb = makeFeeBumpTx(feeSource, v1->getEnvelope());
                    auto tx = makeFeeBumpV2(
                        *app, fb,
                        {mlDsaSig(key, networkID, v1->getContentsHash(),
                                  scopeOf({0}))});
                    REQUIRE(validationCode(*app, tx) == txBAD_AUTH);
                }
            }
            SECTION("ML-DSA inner signature")
            {
                makeMlDsaOnly(a1, key);
                auto v1b = a1.tx({payment(*root, 100)});
                auto hb = v1b->getContentsHash();
                auto inner = makeV2Tx(
                    *app, v1b, {mlDsaSig(key, networkID, hb, scopeOf({0, 1}))});
                auto fees = root->create("fees", amount);
                SECTION("legacy outer")
                {
                    auto fb = makeFeeBumpTx(fees, inner->getEnvelope());
                    auto tx = makeLegacyFeeBump(*app, fb, fees);
                    REQUIRE(validationCode(*app, tx) == txSUCCESS);
                    REQUIRE(applyResult(*app, tx).result.code() ==
                            txFEE_BUMP_INNER_SUCCESS);
                }
                SECTION("V2 outer")
                {
                    auto fb = makeFeeBumpTx(fees, inner->getEnvelope());
                    auto tx = makeFeeBumpV2(
                        *app, fb,
                        {keyedSig(fees, networkID, feeBumpHash(*app, fb),
                                  scopeOf({0}))});
                    REQUIRE(validationCode(*app, tx) == txSUCCESS);
                    REQUIRE(applyResult(*app, tx).result.code() ==
                            txFEE_BUMP_INNER_SUCCESS);
                }
                SECTION("inner bit past the last operation")
                {
                    auto badInner = makeV2Tx(
                        *app, v1b,
                        {mlDsaSig(key, networkID, hb, scopeOf({0, 1, 2}))});
                    auto fb = makeFeeBumpTx(fees, badInner->getEnvelope());
                    auto tx = makeLegacyFeeBump(*app, fb, fees);
                    REQUIRE(validationCode(*app, tx) ==
                            txFEE_BUMP_INNER_FAILED);
                    REQUIRE(tx->getResult()
                                .result.innerResultPair()
                                .result.result.code() == txMALFORMED);
                }
            }
        }

        SECTION("signature checker")
        {
            a1.setOptions(setSigner(fullKeySigner(key)));
            a2.setOptions(setSigner(fullKeySigner(key)));
            auto v1 = a1.tx({payment(*root, 100), payment(*root, 100)});
            auto h = v1->getContentsHash();
            auto protocol = lm.getLastClosedLedgerHeader().header.ledgerVersion;
            auto lcl = lm.getLCLView();
            std::vector<Signer> signers{hashSigner(key)};
            auto makeSigs = [](std::vector<TransactionSignature> const& v) {
                xdr::xvector<TransactionSignature, 20> sigs;
                for (auto const& s : v)
                {
                    sigs.push_back(s);
                }
                return sigs;
            };
            auto sigs =
                makeSigs({mlDsaSig(key, networkID, h, scopeOf({0, 1}))});

            SECTION("verified once across checks")
            {
                SignatureChecker checker(protocol, h, sigs);
                {
                    SignatureChecker::CheckScope scope(checker, 0, *lcl,
                                                       networkID);
                    REQUIRE(checker.checkSignature(signers, 1, &a1ID));
                }
                {
                    SignatureChecker::CheckScope scope(checker, 1, *lcl,
                                                       networkID);
                    REQUIRE(checker.checkSignature(signers, 1, &a1ID));
                }
                {
                    SignatureChecker::CheckScope scope(checker, 2, *lcl,
                                                       networkID);
                    REQUIRE(!checker.checkSignature(signers, 1, &a1ID));
                }
                REQUIRE(checker.checkAllSignaturesUsed());
                REQUIRE(checker.getMlDsaVerificationsForTesting() == 1);
                REQUIRE(checker.getSignerPublicKeyLoadsForTesting() == 1);
            }
            SECTION("one key listed by two accounts is read and verified once")
            {
                auto both =
                    makeSigs({mlDsaSig(key, networkID, h, scopeOf({1, 2}))});
                SignatureChecker checker(protocol, h, both);
                {
                    SignatureChecker::CheckScope scope(checker, 1, *lcl,
                                                       networkID);
                    REQUIRE(checker.checkSignature(signers, 1, &a1ID));
                }
                {
                    SignatureChecker::CheckScope scope(checker, 2, *lcl,
                                                       networkID);
                    REQUIRE(checker.checkSignature(signers, 1, &a2ID));
                }
                REQUIRE(checker.getMlDsaVerificationsForTesting() == 1);
                REQUIRE(checker.getSignerPublicKeyLoadsForTesting() == 1);
            }
            SECTION("two signatures by one key read it once")
            {
                auto two =
                    makeSigs({mlDsaSig(key, networkID, h, scopeOf({0})),
                              mlDsaSig(key, networkID, h, scopeOf({1}))});
                SignatureChecker checker(protocol, h, two);
                for (uint32_t i : {0u, 1u})
                {
                    SignatureChecker::CheckScope scope(checker, i, *lcl,
                                                       networkID);
                    REQUIRE(checker.checkSignature(signers, 1, &a1ID));
                }
                REQUIRE(checker.checkAllSignaturesUsed());
                REQUIRE(checker.getMlDsaVerificationsForTesting() == 2);
                REQUIRE(checker.getSignerPublicKeyLoadsForTesting() == 1);
            }
            SECTION("not verified without a matching signer")
            {
                SignatureChecker checker(protocol, h, sigs);
                SignatureChecker::CheckScope scope(checker, 0, *lcl, networkID);
                REQUIRE(!checker.checkSignature(
                    {hashSigner(makeKey(3)),
                     Signer{KeyUtils::convertKey<SignerKey>(a1.getPublicKey()),
                            1}},
                    1, &a1ID));
                REQUIRE(checker.getMlDsaVerificationsForTesting() == 0);
                REQUIRE(checker.getSignerPublicKeyLoadsForTesting() == 0);
                REQUIRE(!checker.checkAllSignaturesUsed());
            }
            SECTION("not considered outside a check")
            {
                SignatureChecker checker(protocol, h, sigs);
                REQUIRE(!checker.checkSignature(signers, 1, &a1ID));
                REQUIRE(checker.getMlDsaVerificationsForTesting() == 0);
            }
            SECTION("not considered without the account")
            {
                SignatureChecker checker(protocol, h, sigs);
                SignatureChecker::CheckScope scope(checker, 0, *lcl, networkID);
                REQUIRE(!checker.checkSignature(signers, 1));
                REQUIRE(checker.getSignerPublicKeyLoadsForTesting() == 0);
            }
            SECTION("not considered when skipped")
            {
                SignatureChecker checker(protocol, h, sigs);
                checker.skipMlDsaSignatures();
                SignatureChecker::CheckScope scope(checker, 0, *lcl, networkID);
                REQUIRE(!checker.checkSignature(signers, 1, &a1ID));
                REQUIRE(checker.getMlDsaVerificationsForTesting() == 0);
            }
        }

        SECTION("Soroban transaction from an ML-DSA-only account")
        {
            makeMlDsaOnly(a1, key);
            SorobanResources resources;
            resources.instructions = 2'000'000;
            resources.diskReadBytes = 0;
            resources.writeBytes = 3'000;
            auto v1 = createUploadWasmTx(*app, a1, 1000,
                                         DEFAULT_TEST_RESOURCE_FEE, resources);
            auto v2 = makeV2Tx(*app, v1,
                               {mlDsaSig(key, networkID, v1->getContentsHash(),
                                         scopeOf({0, 1}))});
            REQUIRE(validationCode(*app, v2) == txSUCCESS);
            applyOk(*app, v2);
        }

        SECTION("SIGNER_PUBLIC_KEY ledger keys elsewhere")
        {
            a1.setOptions(setSigner(fullKeySigner(key)));
            SECTION("revoke sponsorship")
            {
                auto tx = a1.tx(
                    {revokeSponsorship(signerPublicKeyKey(a1ID, key.keyID))});
                REQUIRE(validationCode(*app, tx) == txFAILED);
                REQUIRE(revokeCode(tx->getResult(), 0) ==
                        REVOKE_SPONSORSHIP_MALFORMED);
            }
            SECTION("Soroban footprint")
            {
                SorobanResources resources;
                resources.instructions = 2'000'000;
                resources.writeBytes = 3'000;
                resources.footprint.readOnly.push_back(
                    signerPublicKeyKey(a1ID, key.keyID));
                auto upload = createUploadWasmOperation(1000);
                LedgerKey codeKey(CONTRACT_CODE);
                codeKey.contractCode().hash = sha256(
                    upload.body.invokeHostFunctionOp().hostFunction.wasm());
                resources.footprint.readWrite.push_back(codeKey);
                auto tx = createUploadWasmTx(
                    *app, a1, 1000, DEFAULT_TEST_RESOURCE_FEE, resources);
                REQUIRE(validationCode(*app, tx) == txSOROBAN_INVALID);
            }
        }
    });
}

#endif
