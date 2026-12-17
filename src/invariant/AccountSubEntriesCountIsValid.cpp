// Copyright 2017 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

#include "invariant/AccountSubEntriesCountIsValid.h"
#include "invariant/InvariantManager.h"
#include "ledger/LedgerTxn.h"
#include "main/Application.h"
#include "transactions/TransactionUtils.h"
#include "util/GlobalChecks.h"
#include "util/Logging.h"
#include "util/UnorderedMap.h"
#include <fmt/format.h>
#include <map>

namespace stellar
{

static bool
isPoolShareTrustline(LedgerEntry const& le)
{
    return le.data.type() == TRUSTLINE &&
           le.data.trustLine().asset.type() == ASSET_TYPE_POOL_SHARE;
}

static int32_t
calculateDelta(LedgerEntry const* current, LedgerEntry const* previous)
{
    int32_t delta = 0;
    if (current)
    {
        if (isPoolShareTrustline(*current))
        {
            delta += 2;
        }
        else
        {
            ++delta;
        }
    }
    if (previous)
    {
        if (isPoolShareTrustline(*previous))
        {
            delta -= 2;
        }
        else
        {
            --delta;
        }
    }
    return delta;
}

static void
updateChangedSubEntriesCount(
    UnorderedMap<AccountID, SubEntriesChange>& subEntriesChange,
    LedgerEntry const* current, LedgerEntry const* previous)
{
    auto valid = current ? current : previous;
    releaseAssert(valid);

    switch (valid->data.type())
    {
    case ACCOUNT:
    {
        auto accountID = valid->data.account().accountID;
        auto& change = subEntriesChange[accountID];
        change.numSubEntries =
            (current ? int32_t(current->data.account().numSubEntries) : 0) -
            (previous ? int32_t(previous->data.account().numSubEntries) : 0);
        change.signers = (current ? int32_t(getSignersSubEntryCount(
                                        current->data.account().signers))
                                  : 0) -
                         (previous ? int32_t(getSignersSubEntryCount(
                                         previous->data.account().signers))
                                   : 0);
        change.calculatedSubEntries += change.signers;
        break;
    }
    case TRUSTLINE:
    {
        auto accountID = valid->data.trustLine().accountID;
        subEntriesChange[accountID].calculatedSubEntries +=
            calculateDelta(current, previous);
        break;
    }
    case OFFER:
    {
        auto accountID = valid->data.offer().sellerID;
        subEntriesChange[accountID].calculatedSubEntries +=
            calculateDelta(current, previous);
        break;
    }
    case DATA:
    {
        auto accountID = valid->data.data().accountID;
        subEntriesChange[accountID].calculatedSubEntries +=
            calculateDelta(current, previous);
        break;
    }
    case CLAIMABLE_BALANCE:
    case LIQUIDITY_POOL:
    case CONTRACT_DATA:
    case CONTRACT_CODE:
    case CONFIG_SETTING:
    case TTL:
#ifdef CAP_0092_ML_DSA_SIGNATURES
    case SIGNER_PUBLIC_KEY:
#endif
        // Claimable balances, liquidity pools, contract data, configuration
        // settings, and TTL entries are not subentries
        break;
    default:
        abort();
    }
}

static void
updateChangedSubEntriesCount(
    UnorderedMap<AccountID, SubEntriesChange>& subEntriesChange,
    std::shared_ptr<InternalLedgerEntry const> const& genCurrent,
    std::shared_ptr<InternalLedgerEntry const> const& genPrevious)
{
    auto type = genCurrent ? genCurrent->type() : genPrevious->type();
    if (type == InternalLedgerEntryType::LEDGER_ENTRY)
    {
        auto const* current = genCurrent ? &genCurrent->ledgerEntry() : nullptr;
        auto const* previous =
            genPrevious ? &genPrevious->ledgerEntry() : nullptr;
        updateChangedSubEntriesCount(subEntriesChange, current, previous);
    }
}

#ifdef CAP_0092_ML_DSA_SIGNATURES
// Each SIGNER_KEY_TYPE_PUBLIC_KEY_HASH signer must come with exactly one
// SIGNER_PUBLIC_KEY entry of the same account, key ID and type, and vice versa.
// Counts +1 per signer and -1 per entry in `le`, times `sign`.
static void
updateSignerPublicKeyBalance(
    std::map<std::pair<LedgerKey, int32_t>, int32_t>& balance,
    LedgerEntry const& le, int32_t sign)
{
    if (le.data.type() == ACCOUNT)
    {
        auto const& ae = le.data.account();
        for (auto const& s : ae.signers)
        {
            if (s.key.type() == SIGNER_KEY_TYPE_PUBLIC_KEY_HASH)
            {
                auto const& h = s.key.publicKeyHash();
                balance[{signerPublicKeyKey(ae.accountID, h.keyID),
                         static_cast<int32_t>(h.type)}] += sign;
            }
        }
    }
    else if (le.data.type() == SIGNER_PUBLIC_KEY)
    {
        auto const& spk = le.data.signerPublicKey();
        balance[{signerPublicKeyKey(spk.accountID, spk.keyID),
                 static_cast<int32_t>(spk.publicKey.type())}] -= sign;
    }
}
#endif

AccountSubEntriesCountIsValid::AccountSubEntriesCountIsValid()
    : Invariant(false)
{
}

std::shared_ptr<Invariant>
AccountSubEntriesCountIsValid::registerInvariant(Application& app)
{
    return app.getInvariantManager()
        .registerInvariant<AccountSubEntriesCountIsValid>();
}

std::string
AccountSubEntriesCountIsValid::getName() const
{
    return "AccountSubEntriesCountIsValid";
}

std::string
AccountSubEntriesCountIsValid::checkOnOperationApply(
    Operation const& operation, OperationResult const& result,
    LedgerTxnDelta const& ltxDelta, std::vector<ContractEvent> const& events,
    AppConnector&)
{
    UnorderedMap<AccountID, SubEntriesChange> subEntriesChange;
    for (auto const& entryDelta : ltxDelta.entry)
    {
        updateChangedSubEntriesCount(subEntriesChange,
                                     entryDelta.second.current,
                                     entryDelta.second.previous);
    }

    for (auto const& kv : subEntriesChange)
    {
        auto const& change = kv.second;
        if (change.numSubEntries != change.calculatedSubEntries)
        {
            return fmt::format(
                FMT_STRING("Change in Account {} numSubEntries ({:d}) does not"
                           " match change in number of subentries ({:d})"),
                KeyUtils::toStrKey(kv.first), change.numSubEntries,
                change.calculatedSubEntries);
        }
    }

    for (auto const& entryDelta : ltxDelta.entry)
    {
        if (entryDelta.second.current)
        {
            continue;
        }
        releaseAssert(entryDelta.second.previous);

        auto const& genPrevious = *entryDelta.second.previous;
        if (genPrevious.type() != InternalLedgerEntryType::LEDGER_ENTRY)
        {
            continue;
        }

        auto const& previous = genPrevious.ledgerEntry();
        if (previous.data.type() == ACCOUNT)
        {
            auto const& account = previous.data.account();
            auto const& change = subEntriesChange[account.accountID];
            int32_t numSigners =
                account.numSubEntries + change.numSubEntries - change.signers;
            auto signerSubEntries =
                static_cast<int32_t>(getSignersSubEntryCount(account.signers));
            if (numSigners != signerSubEntries)
            {
                int32_t otherSubEntries =
                    static_cast<int32_t>(account.numSubEntries) -
                    signerSubEntries;
                return fmt::format(
                    FMT_STRING(
                        "Deleted Account {} has {:d} subentries other than"
                        " signers"),
                    KeyUtils::toStrKey(account.accountID), otherSubEntries);
            }
        }
    }

#ifdef CAP_0092_ML_DSA_SIGNATURES
    std::map<std::pair<LedgerKey, int32_t>, int32_t> balance;
    for (auto const& entryDelta : ltxDelta.entry)
    {
        for (auto const& [genLe, sign] :
             {std::make_pair(entryDelta.second.current, 1),
              std::make_pair(entryDelta.second.previous, -1)})
        {
            if (genLe && genLe->type() == InternalLedgerEntryType::LEDGER_ENTRY)
            {
                updateSignerPublicKeyBalance(balance, genLe->ledgerEntry(),
                                             sign);
            }
        }
    }
    for (auto const& [k, v] : balance)
    {
        if (v != 0)
        {
            return fmt::format(
                FMT_STRING("Account {} signer public key entries do not match "
                           "its signers"),
                KeyUtils::toStrKey(k.first.signerPublicKey().accountID));
        }
    }
#endif
    return {};
}
}
