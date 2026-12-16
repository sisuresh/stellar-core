// Copyright 2026 Stellar Development Foundation and contributors. Licensed
// under the Apache License, Version 2.0. See the COPYING file at the root
// of this distribution or at http://www.apache.org/licenses/LICENSE-2.0

// ML-DSA-65 (FIPS 204) signature verification via the RustCrypto `ml-dsa`
// crate, exposed to C++ over the cxx bridge.

#[cfg(feature = "next")]
use ml_dsa::{EncodedSignature, EncodedVerifyingKey, MlDsa65, Signature, VerifyingKey};

#[cfg(feature = "next")]
const PUBLIC_KEY_LEN: usize = 1952;
#[cfg(feature = "next")]
const SIGNATURE_LEN: usize = 3309;

// ML-DSA.Verify with an empty context string. Returns false for a malformed
// signature.
//
// # Safety
// `public_key` must point to 1952 readable bytes, `signature` to 3309, and
// `message`/`message_len` must describe a valid readable region (or len 0).
#[cfg(feature = "next")]
pub(crate) unsafe fn verify_ml_dsa_65_signature(
    public_key: *const u8,
    signature: *const u8,
    message: *const u8,
    message_len: usize,
) -> bool {
    let _span = tracy_span!("verify_ml_dsa_65_signature");
    let pk = std::slice::from_raw_parts(public_key, PUBLIC_KEY_LEN);
    let sig = std::slice::from_raw_parts(signature, SIGNATURE_LEN);
    let msg: &[u8] = if message_len == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(message, message_len)
    };
    let Ok(pk): Result<&EncodedVerifyingKey<MlDsa65>, _> = pk.try_into() else {
        return false;
    };
    let Ok(sig): Result<&EncodedSignature<MlDsa65>, _> = sig.try_into() else {
        return false;
    };
    let Some(sig) = Signature::<MlDsa65>::decode(sig) else {
        return false;
    };
    VerifyingKey::<MlDsa65>::decode(pk).verify_with_context(msg, &[], &sig)
}

#[cfg(not(feature = "next"))]
pub(crate) unsafe fn verify_ml_dsa_65_signature(
    _public_key: *const u8,
    _signature: *const u8,
    _message: *const u8,
    _message_len: usize,
) -> bool {
    false
}

#[cfg(all(feature = "next", feature = "testutils"))]
fn signing_key(seed: *const u8) -> ml_dsa::SigningKey<MlDsa65> {
    let seed = unsafe { *(seed as *const [u8; 32]) };
    ml_dsa::SigningKey::<MlDsa65>::from_seed(&seed.into())
}

// # Safety
// `seed` must point to 32 readable bytes and `out` to 1952 writable bytes.
#[cfg(all(feature = "next", feature = "testutils"))]
pub(crate) unsafe fn ml_dsa_65_public_key_from_seed(seed: *const u8, out: *mut u8) {
    let pk = signing_key(seed).expanded_key().verifying_key().encode();
    std::ptr::copy_nonoverlapping(pk.as_ptr(), out, PUBLIC_KEY_LEN);
}

// # Safety
// `seed` must point to 32 readable bytes, `message`/`message_len` must describe
// a valid readable region (or len 0), and `out` must point to 3309 writable
// bytes.
#[cfg(all(feature = "next", feature = "testutils"))]
pub(crate) unsafe fn ml_dsa_65_sign(
    seed: *const u8,
    message: *const u8,
    message_len: usize,
    out: *mut u8,
) {
    let msg: &[u8] = if message_len == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(message, message_len)
    };
    let sig = signing_key(seed)
        .expanded_key()
        .sign_deterministic(msg, &[])
        .expect("deterministic signing")
        .encode();
    std::ptr::copy_nonoverlapping(sig.as_ptr(), out, SIGNATURE_LEN);
}

#[cfg(not(all(feature = "next", feature = "testutils")))]
pub(crate) unsafe fn ml_dsa_65_public_key_from_seed(_seed: *const u8, _out: *mut u8) {
    panic!("ML-DSA test support is not built")
}

#[cfg(not(all(feature = "next", feature = "testutils")))]
pub(crate) unsafe fn ml_dsa_65_sign(
    _seed: *const u8,
    _message: *const u8,
    _message_len: usize,
    _out: *mut u8,
) {
    panic!("ML-DSA test support is not built")
}
