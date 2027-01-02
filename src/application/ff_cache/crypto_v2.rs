//! Pure-Rust cryptographic primitives and MediaTidy `ff-cache-v2` CBOR envelope codec.
//!
//! Implements RFC 7748 X25519, RFC 5869 HKDF-SHA256, RFC 8439 ChaCha20-Poly1305,
//! draft-irtf-cfrg-xchacha HChaCha20 / XChaCha20-Poly1305, and HMAC-SHA512 using only
//! dependencies already locked in `lux-plugins`.

use std::{
    fmt,
    io::{Read, Write},
};

use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD as BASE64_STD, URL_SAFE as BASE64_URL},
};
use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use hmac::{Hmac, Mac};
use rand_core::{OsRng, RngCore};
use sha2::{Digest, Sha256, Sha512};
use subtle::ConstantTimeEq;

use super::cbor::{self, CborValue};

const MAX_DECOMPRESSED_BYTES: usize = 8 * 1024 * 1024;
type HmacSha256 = Hmac<Sha256>;
type HmacSha512 = Hmac<Sha512>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CryptoError {
    InvalidKey(&'static str),
    DegenerateSharedSecret,
    AuthTagMismatch,
    Envelope(&'static str),
    Compression(&'static str),
}

impl fmt::Display for CryptoError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidKey(reason) => write!(formatter, "invalid key: {reason}"),
            Self::DegenerateSharedSecret => formatter.write_str("degenerate X25519 shared secret"),
            Self::AuthTagMismatch => formatter.write_str("AEAD authentication tag mismatch"),
            Self::Envelope(reason) => write!(formatter, "invalid v2 envelope: {reason}"),
            Self::Compression(reason) => write!(formatter, "v2 compression error: {reason}"),
        }
    }
}

impl std::error::Error for CryptoError {}

// ---------------------------------------------------------------------------
// RFC 7748 X25519 over GF(2^255 - 19) using 16x16-bit signed limbs (TweetNaCl)
// ---------------------------------------------------------------------------

type Fe = [i64; 16];

const FE_ZERO: Fe = [0; 16];
const FE_ONE: Fe = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
const FE_121665: Fe = [0xDB41, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
const X25519_BASEPOINT: [u8; 32] = [
    9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

fn fe_carry(o: &mut Fe) {
    for i in 0..16 {
        let c = o[i] >> 16;
        if i < 15 {
            o[i + 1] += c;
        } else {
            o[0] += c * 38;
        }
        o[i] -= c << 16;
    }
}

fn fe_cswap(p: &mut Fe, q: &mut Fe, swap: u8) {
    let mask = -(i64::from(swap & 1));
    for i in 0..16 {
        let diff = mask & (p[i] ^ q[i]);
        p[i] ^= diff;
        q[i] ^= diff;
    }
}

fn fe_from_bytes(bytes: &[u8; 32]) -> Fe {
    let mut o = FE_ZERO;
    for i in 0..16 {
        o[i] = i64::from(bytes[2 * i]) + (i64::from(bytes[2 * i + 1]) << 8);
    }
    o[15] &= 0x7FFF;
    o
}

fn fe_to_bytes(n: &Fe) -> [u8; 32] {
    let mut t = *n;
    fe_carry(&mut t);
    fe_carry(&mut t);
    fe_carry(&mut t);
    let mut m = FE_ZERO;
    for _ in 0..2 {
        m[0] = t[0] - 0xFFED;
        for i in 1..15 {
            m[i] = t[i] - 0xFFFF - ((m[i - 1] >> 16) & 1);
            m[i - 1] &= 0xFFFF;
        }
        m[15] = t[15] - 0x7FFF - ((m[14] >> 16) & 1);
        let borrow = ((m[15] >> 16) & 1) as u8;
        m[14] &= 0xFFFF;
        fe_cswap(&mut t, &mut m, 1 - borrow);
    }
    let mut out = [0u8; 32];
    for i in 0..16 {
        out[2 * i] = (t[i] & 0xFF) as u8;
        out[2 * i + 1] = ((t[i] >> 8) & 0xFF) as u8;
    }
    out
}

fn fe_add(a: &Fe, b: &Fe) -> Fe {
    let mut o = FE_ZERO;
    for i in 0..16 {
        o[i] = a[i] + b[i];
    }
    o
}

fn fe_sub(a: &Fe, b: &Fe) -> Fe {
    let mut o = FE_ZERO;
    for i in 0..16 {
        o[i] = a[i] - b[i];
    }
    o
}

fn fe_mul(a: &Fe, b: &Fe) -> Fe {
    let mut prod = [0i64; 31];
    for i in 0..16 {
        for j in 0..16 {
            prod[i + j] += a[i] * b[j];
        }
    }
    for i in 0..15 {
        prod[i] += 38 * prod[i + 16];
    }
    let mut o = FE_ZERO;
    o.copy_from_slice(&prod[..16]);
    fe_carry(&mut o);
    fe_carry(&mut o);
    o
}

fn fe_sq(a: &Fe) -> Fe {
    fe_mul(a, a)
}

fn fe_inv(i: &Fe) -> Fe {
    let mut c = *i;
    for a in (0..=253).rev() {
        c = fe_sq(&c);
        if a != 2 && a != 4 {
            c = fe_mul(&c, i);
        }
    }
    c
}

pub fn x25519(scalar: &[u8; 32], u_coord: &[u8; 32]) -> [u8; 32] {
    let mut clamped = *scalar;
    clamped[0] &= 248;
    clamped[31] = (clamped[31] & 127) | 64;

    let x1 = fe_from_bytes(u_coord);
    let mut x2 = FE_ONE;
    let mut z2 = FE_ZERO;
    let mut x3 = x1;
    let mut z3 = FE_ONE;
    let mut swap = 0u8;

    for t in (0..=254).rev() {
        let bit = (clamped[t >> 3] >> (t & 7)) & 1;
        swap ^= bit;
        fe_cswap(&mut x2, &mut x3, swap);
        fe_cswap(&mut z2, &mut z3, swap);
        swap = bit;

        let a = fe_add(&x2, &z2);
        let aa = fe_sq(&a);
        let b = fe_sub(&x2, &z2);
        let bb = fe_sq(&b);
        let e = fe_sub(&aa, &bb);
        let c = fe_add(&x3, &z3);
        let d = fe_sub(&x3, &z3);
        let da = fe_mul(&d, &a);
        let cb = fe_mul(&c, &b);
        let x3_new = fe_sq(&fe_add(&da, &cb));
        let z3_new = fe_mul(&x1, &fe_sq(&fe_sub(&da, &cb)));
        let x2_new = fe_mul(&aa, &bb);
        let z2_new = fe_mul(&e, &fe_add(&aa, &fe_mul(&FE_121665, &e)));

        x2 = x2_new;
        z2 = z2_new;
        x3 = x3_new;
        z3 = z3_new;
    }

    fe_cswap(&mut x2, &mut x3, swap);
    fe_cswap(&mut z2, &mut z3, swap);

    let inv_z2 = fe_inv(&z2);
    fe_to_bytes(&fe_mul(&x2, &inv_z2))
}

pub fn x25519_public_key(private_key: &[u8; 32]) -> [u8; 32] {
    x25519(private_key, &X25519_BASEPOINT)
}

pub fn x25519_generate_keypair() -> ([u8; 32], [u8; 32]) {
    let mut priv_key = [0u8; 32];
    OsRng.fill_bytes(&mut priv_key);
    let pub_key = x25519_public_key(&priv_key);
    (priv_key, pub_key)
}

// ---------------------------------------------------------------------------
// RFC 5869 HKDF-SHA256
// ---------------------------------------------------------------------------

pub fn hkdf_sha256(ikm: &[u8], salt: &[u8], info: &[u8], length: usize) -> Vec<u8> {
    let zero_salt = [0u8; 32];
    let actual_salt = if salt.is_empty() {
        &zero_salt[..]
    } else {
        salt
    };
    let mut prk_mac = match HmacSha256::new_from_slice(actual_salt) {
        Ok(mac) => mac,
        Err(_) => return Vec::new(),
    };
    prk_mac.update(ikm);
    let prk = prk_mac.finalize().into_bytes();

    let mut okm = Vec::with_capacity(length);
    let mut prev: Vec<u8> = Vec::new();
    let mut counter: u8 = 1;
    while okm.len() < length {
        let mut mac = match HmacSha256::new_from_slice(&prk) {
            Ok(mac) => mac,
            Err(_) => return Vec::new(),
        };
        mac.update(&prev);
        mac.update(info);
        mac.update(&[counter]);
        let block = mac.finalize().into_bytes();
        prev = block.to_vec();
        let remaining = length - okm.len();
        okm.extend_from_slice(&block[..remaining.min(block.len())]);
        counter = counter.wrapping_add(1);
    }
    okm
}

// ---------------------------------------------------------------------------
// RFC 8439 ChaCha20, Poly1305, and HChaCha20 / XChaCha20-Poly1305
// ---------------------------------------------------------------------------

#[inline]
fn quarter_round(state: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    state[a] = state[a].wrapping_add(state[b]);
    state[d] = (state[d] ^ state[a]).rotate_left(16);
    state[c] = state[c].wrapping_add(state[d]);
    state[b] = (state[b] ^ state[c]).rotate_left(12);
    state[a] = state[a].wrapping_add(state[b]);
    state[d] = (state[d] ^ state[a]).rotate_left(8);
    state[c] = state[c].wrapping_add(state[d]);
    state[b] = (state[b] ^ state[c]).rotate_left(7);
}

fn read_u32_le(bytes: &[u8]) -> u32 {
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn chacha20_core(mut state: [u32; 16]) -> [u32; 16] {
    for _ in 0..10 {
        quarter_round(&mut state, 0, 4, 8, 12);
        quarter_round(&mut state, 1, 5, 9, 13);
        quarter_round(&mut state, 2, 6, 10, 14);
        quarter_round(&mut state, 3, 7, 11, 15);
        quarter_round(&mut state, 0, 5, 10, 15);
        quarter_round(&mut state, 1, 6, 11, 12);
        quarter_round(&mut state, 2, 7, 8, 13);
        quarter_round(&mut state, 3, 4, 9, 14);
    }
    state
}

fn chacha20_block(key: &[u8; 32], counter: u32, nonce12: &[u8; 12]) -> [u8; 64] {
    let initial = [
        0x6170_7865,
        0x3320_646E,
        0x7962_2D32,
        0x6B20_6574,
        read_u32_le(&key[0..4]),
        read_u32_le(&key[4..8]),
        read_u32_le(&key[8..12]),
        read_u32_le(&key[12..16]),
        read_u32_le(&key[16..20]),
        read_u32_le(&key[20..24]),
        read_u32_le(&key[24..28]),
        read_u32_le(&key[28..32]),
        counter,
        read_u32_le(&nonce12[0..4]),
        read_u32_le(&nonce12[4..8]),
        read_u32_le(&nonce12[8..12]),
    ];
    let worked = chacha20_core(initial);
    let mut out = [0u8; 64];
    for i in 0..16 {
        let word = worked[i].wrapping_add(initial[i]).to_le_bytes();
        out[i * 4..i * 4 + 4].copy_from_slice(&word);
    }
    out
}

pub fn hchacha20(key: &[u8; 32], nonce16: &[u8; 16]) -> [u8; 32] {
    let initial = [
        0x6170_7865,
        0x3320_646E,
        0x7962_2D32,
        0x6B20_6574,
        read_u32_le(&key[0..4]),
        read_u32_le(&key[4..8]),
        read_u32_le(&key[8..12]),
        read_u32_le(&key[12..16]),
        read_u32_le(&key[16..20]),
        read_u32_le(&key[20..24]),
        read_u32_le(&key[24..28]),
        read_u32_le(&key[28..32]),
        read_u32_le(&nonce16[0..4]),
        read_u32_le(&nonce16[4..8]),
        read_u32_le(&nonce16[8..12]),
        read_u32_le(&nonce16[12..16]),
    ];
    let worked = chacha20_core(initial);
    let mut out = [0u8; 32];
    for i in 0..4 {
        out[i * 4..i * 4 + 4].copy_from_slice(&worked[i].to_le_bytes());
        out[16 + i * 4..16 + i * 4 + 4].copy_from_slice(&worked[12 + i].to_le_bytes());
    }
    out
}

fn chacha20_xor(key: &[u8; 32], initial_counter: u32, nonce12: &[u8; 12], data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    let mut counter = initial_counter;
    for chunk in data.chunks(64) {
        let block = chacha20_block(key, counter, nonce12);
        counter = counter.wrapping_add(1);
        for (byte, mask) in chunk.iter().zip(block.iter()) {
            out.push(byte ^ mask);
        }
    }
    out
}

/// Poly1305 MAC (RFC 8439 §2.5) using 5x26-bit limbs in u128.
fn poly1305_mac(key32: &[u8; 32], msg: &[u8]) -> [u8; 16] {
    let t0 = u64::from(read_u32_le(&key32[0..4]));
    let t1 = u64::from(read_u32_le(&key32[4..8]));
    let t2 = u64::from(read_u32_le(&key32[8..12]));
    let t3 = u64::from(read_u32_le(&key32[12..16]));

    // Clamp r and split into 5x26-bit limbs.
    let r0 = (t0 & 0x03FF_FFFF) as u128;
    let r1 = (((t0 >> 26) | (t1 << 6)) & 0x03FF_FF03) as u128;
    let r2 = (((t1 >> 20) | (t2 << 12)) & 0x03FF_C0FF) as u128;
    let r3 = (((t2 >> 14) | (t3 << 18)) & 0x03F0_3FFF) as u128;
    let r4 = ((t3 >> 8) & 0x000F_FFFF) as u128;

    let s1 = r1 * 5;
    let s2 = r2 * 5;
    let s3 = r3 * 5;
    let s4 = r4 * 5;

    let mut h0: u128 = 0;
    let mut h1: u128 = 0;
    let mut h2: u128 = 0;
    let mut h3: u128 = 0;
    let mut h4: u128 = 0;

    for chunk in msg.chunks(16) {
        let mut block = [0u8; 17];
        block[..chunk.len()].copy_from_slice(chunk);
        block[chunk.len()] = 1;

        let b0 = u64::from(read_u32_le(&block[0..4]));
        let b1 = u64::from(read_u32_le(&block[4..8]));
        let b2 = u64::from(read_u32_le(&block[8..12]));
        let b3 = u64::from(read_u32_le(&block[12..16]));
        let hibit = u64::from(block[16]);

        h0 += (b0 & 0x03FF_FFFF) as u128;
        h1 += (((b0 >> 26) | (b1 << 6)) & 0x03FF_FFFF) as u128;
        h2 += (((b1 >> 20) | (b2 << 12)) & 0x03FF_FFFF) as u128;
        h3 += (((b2 >> 14) | (b3 << 18)) & 0x03FF_FFFF) as u128;
        h4 += ((b3 >> 8) | (hibit << 24)) as u128;

        let d0 = h0 * r0 + h1 * s4 + h2 * s3 + h3 * s2 + h4 * s1;
        let d1 = h0 * r1 + h1 * r0 + h2 * s4 + h3 * s3 + h4 * s2;
        let d2 = h0 * r2 + h1 * r1 + h2 * r0 + h3 * s4 + h4 * s3;
        let d3 = h0 * r3 + h1 * r2 + h2 * r1 + h3 * r0 + h4 * s4;
        let d4 = h0 * r4 + h1 * r3 + h2 * r2 + h3 * r1 + h4 * r0;

        let mut c = d0 >> 26;
        h0 = d0 & 0x03FF_FFFF;
        let d1 = d1 + c;
        c = d1 >> 26;
        h1 = d1 & 0x03FF_FFFF;
        let d2 = d2 + c;
        c = d2 >> 26;
        h2 = d2 & 0x03FF_FFFF;
        let d3 = d3 + c;
        c = d3 >> 26;
        h3 = d3 & 0x03FF_FFFF;
        let d4 = d4 + c;
        c = d4 >> 26;
        h4 = d4 & 0x03FF_FFFF;
        h0 += c * 5;
        c = h0 >> 26;
        h0 &= 0x03FF_FFFF;
        h1 += c;
    }

    // Final carry propagation and conditional subtraction of 2^130 - 5.
    let mut c = h1 >> 26;
    h1 &= 0x03FF_FFFF;
    h2 += c;
    c = h2 >> 26;
    h2 &= 0x03FF_FFFF;
    h3 += c;
    c = h3 >> 26;
    h3 &= 0x03FF_FFFF;
    h4 += c;
    c = h4 >> 26;
    h4 &= 0x03FF_FFFF;
    h0 += c * 5;
    c = h0 >> 26;
    h0 &= 0x03FF_FFFF;
    h1 += c;

    let mut g0 = h0 + 5;
    c = g0 >> 26;
    g0 &= 0x03FF_FFFF;
    let mut g1 = h1 + c;
    c = g1 >> 26;
    g1 &= 0x03FF_FFFF;
    let mut g2 = h2 + c;
    c = g2 >> 26;
    g2 &= 0x03FF_FFFF;
    let mut g3 = h3 + c;
    c = g3 >> 26;
    g3 &= 0x03FF_FFFF;
    let g4 = h4.wrapping_add(c).wrapping_sub(1 << 26);

    let mask = (g4 >> 127).wrapping_sub(1);
    let nmask = !mask;
    h0 = (h0 & nmask) | (g0 & mask);
    h1 = (h1 & nmask) | (g1 & mask);
    h2 = (h2 & nmask) | (g2 & mask);
    h3 = (h3 & nmask) | (g3 & mask);
    h4 = (h4 & nmask) | (g4 & mask);

    let acc: u128 = h0 | (h1 << 26) | (h2 << 52) | (h3 << 78) | (h4 << 104);
    let s = u128::from_le_bytes([
        key32[16], key32[17], key32[18], key32[19], key32[20], key32[21], key32[22], key32[23],
        key32[24], key32[25], key32[26], key32[27], key32[28], key32[29], key32[30], key32[31],
    ]);
    acc.wrapping_add(s).to_le_bytes()
}

fn poly1305_aead_tag(otk: &[u8; 32], aad: &[u8], ciphertext: &[u8]) -> [u8; 16] {
    let aad_pad = (16 - (aad.len() % 16)) % 16;
    let ct_pad = (16 - (ciphertext.len() % 16)) % 16;
    let mut mac_data = Vec::with_capacity(aad.len() + aad_pad + ciphertext.len() + ct_pad + 16);
    mac_data.extend_from_slice(aad);
    mac_data.resize(mac_data.len() + aad_pad, 0);
    mac_data.extend_from_slice(ciphertext);
    mac_data.resize(mac_data.len() + ct_pad, 0);
    mac_data.extend_from_slice(&(aad.len() as u64).to_le_bytes());
    mac_data.extend_from_slice(&(ciphertext.len() as u64).to_le_bytes());
    poly1305_mac(otk, &mac_data)
}

fn chacha20_poly1305_encrypt(
    key: &[u8; 32],
    nonce12: &[u8; 12],
    plaintext: &[u8],
    aad: &[u8],
) -> Vec<u8> {
    let block0 = chacha20_block(key, 0, nonce12);
    let mut otk = [0u8; 32];
    otk.copy_from_slice(&block0[..32]);
    let mut ciphertext = chacha20_xor(key, 1, nonce12, plaintext);
    let tag = poly1305_aead_tag(&otk, aad, &ciphertext);
    ciphertext.extend_from_slice(&tag);
    ciphertext
}

fn chacha20_poly1305_decrypt(
    key: &[u8; 32],
    nonce12: &[u8; 12],
    ciphertext_and_tag: &[u8],
    aad: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    if ciphertext_and_tag.len() < 16 {
        return Err(CryptoError::AuthTagMismatch);
    }
    let split = ciphertext_and_tag.len() - 16;
    let ciphertext = &ciphertext_and_tag[..split];
    let received_tag = &ciphertext_and_tag[split..];
    let block0 = chacha20_block(key, 0, nonce12);
    let mut otk = [0u8; 32];
    otk.copy_from_slice(&block0[..32]);
    let expected_tag = poly1305_aead_tag(&otk, aad, ciphertext);
    if expected_tag.ct_eq(received_tag).unwrap_u8() != 1 {
        return Err(CryptoError::AuthTagMismatch);
    }
    Ok(chacha20_xor(key, 1, nonce12, ciphertext))
}

pub fn xchacha20_poly1305_encrypt(
    key: &[u8; 32],
    nonce24: &[u8; 24],
    plaintext: &[u8],
    aad: &[u8],
) -> Vec<u8> {
    let mut nonce16 = [0u8; 16];
    nonce16.copy_from_slice(&nonce24[..16]);
    let subkey = hchacha20(key, &nonce16);
    let mut nonce12 = [0u8; 12];
    nonce12[4..12].copy_from_slice(&nonce24[16..24]);
    chacha20_poly1305_encrypt(&subkey, &nonce12, plaintext, aad)
}

pub fn xchacha20_poly1305_decrypt(
    key: &[u8; 32],
    nonce24: &[u8; 24],
    ciphertext_and_tag: &[u8],
    aad: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let mut nonce16 = [0u8; 16];
    nonce16.copy_from_slice(&nonce24[..16]);
    let subkey = hchacha20(key, &nonce16);
    let mut nonce12 = [0u8; 12];
    nonce12[4..12].copy_from_slice(&nonce24[16..24]);
    chacha20_poly1305_decrypt(&subkey, &nonce12, ciphertext_and_tag, aad)
}

// ---------------------------------------------------------------------------
// MediaTidy ff-cache-v2 envelope codec
// ---------------------------------------------------------------------------

pub fn parse_key_32(raw: &str) -> Result<[u8; 32], CryptoError> {
    let cleaned = raw.trim();
    if cleaned.is_empty() {
        return Err(CryptoError::InvalidKey("empty key"));
    }
    if cleaned.len() == 64
        && let Ok(decoded) = hex::decode(cleaned)
        && decoded.len() == 32
    {
        let mut key = [0u8; 32];
        key.copy_from_slice(&decoded);
        return Ok(key);
    }
    let pad = "=".repeat((4 - cleaned.len() % 4) % 4);
    let padded = format!("{cleaned}{pad}");
    for decoded in [BASE64_STD.decode(&padded), BASE64_URL.decode(&padded)] {
        if let Ok(bytes) = decoded
            && bytes.len() == 32
        {
            let mut key = [0u8; 32];
            key.copy_from_slice(&bytes);
            return Ok(key);
        }
    }
    Err(CryptoError::InvalidKey(
        "key must decode to 32 bytes (hex or base64)",
    ))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FfV2Keys {
    pub shared_secret: [u8; 32],
    pub req_enc_key: [u8; 32],
    pub resp_enc_key: [u8; 32],
    pub sig_key: [u8; 32],
}

pub fn derive_v2_directional_keys(shared_secret: &[u8; 32], salt: &[u8], info: &[u8]) -> FfV2Keys {
    let material = hkdf_sha256(shared_secret, salt, info, 96);
    let mut req_enc_key = [0u8; 32];
    let mut resp_enc_key = [0u8; 32];
    let mut sig_key = [0u8; 32];
    if material.len() == 96 {
        req_enc_key.copy_from_slice(&material[0..32]);
        resp_enc_key.copy_from_slice(&material[32..64]);
        sig_key.copy_from_slice(&material[64..96]);
    }
    FfV2Keys {
        shared_secret: *shared_secret,
        req_enc_key,
        resp_enc_key,
        sig_key,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn sign_v2_request(
    sig_key: &[u8; 32],
    method: &str,
    path: &str,
    timestamp: &str,
    nonce_hex: &str,
    body: &[u8],
    client_id: &str,
    key_id: &str,
) -> Result<String, CryptoError> {
    let body_sha256 = hex::encode(Sha256::digest(body));
    let canonical = format!(
        "ff-cache-v2\n{}\n{}\n{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        path,
        client_id,
        key_id,
        timestamp,
        nonce_hex,
        body_sha256
    );
    let mut mac = HmacSha512::new_from_slice(sig_key)
        .map_err(|_| CryptoError::InvalidKey("hmac-sha512 key"))?;
    mac.update(canonical.as_bytes());
    Ok(BASE64_STD.encode(mac.finalize().into_bytes()))
}

fn zlib_compress(data: &[u8]) -> Result<Vec<u8>, CryptoError> {
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(data)
        .map_err(|_| CryptoError::Compression("zlib write failed"))?;
    encoder
        .finish()
        .map_err(|_| CryptoError::Compression("zlib finish failed"))
}

fn zlib_decompress_bounded(data: &[u8]) -> Result<Vec<u8>, CryptoError> {
    let decoder = ZlibDecoder::new(data);
    let mut limited = decoder.take((MAX_DECOMPRESSED_BYTES + 1) as u64);
    let mut out = Vec::new();
    limited
        .read_to_end(&mut out)
        .map_err(|_| CryptoError::Compression("zlib inflate failed"))?;
    if out.len() > MAX_DECOMPRESSED_BYTES {
        return Err(CryptoError::Compression(
            "decompressed payload exceeds safety limit",
        ));
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub fn seal_v2_envelope(
    plaintext: &[u8],
    server_public_key: &[u8; 32],
    key_id: &str,
    salt: &[u8],
    info: &[u8],
    compress: bool,
    aad: &[u8],
    ephemeral_private_key: Option<[u8; 32]>,
    nonce24: Option<[u8; 24]>,
) -> Result<(Vec<u8>, FfV2Keys, [u8; 32]), CryptoError> {
    let (eph_priv, eph_pub) = match ephemeral_private_key {
        Some(priv_key) => (priv_key, x25519_public_key(&priv_key)),
        None => x25519_generate_keypair(),
    };
    let shared = x25519(&eph_priv, server_public_key);
    if shared == [0u8; 32] {
        return Err(CryptoError::DegenerateSharedSecret);
    }
    let keys = derive_v2_directional_keys(&shared, salt, info);
    let payload = if compress {
        zlib_compress(plaintext)?
    } else {
        plaintext.to_vec()
    };
    let nonce = match nonce24 {
        Some(n) => n,
        None => {
            let mut n = [0u8; 24];
            OsRng.fill_bytes(&mut n);
            n
        }
    };
    let ciphertext = xchacha20_poly1305_encrypt(&keys.req_enc_key, &nonce, &payload, aad);
    let envelope = CborValue::Map(vec![
        (CborValue::Text("version".to_owned()), CborValue::Int(2)),
        (
            CborValue::Text("eKeyId".to_owned()),
            CborValue::Text(key_id.to_owned()),
        ),
        (
            CborValue::Text("nonce".to_owned()),
            CborValue::Bytes(nonce.to_vec()),
        ),
        (
            CborValue::Text("ciphertext".to_owned()),
            CborValue::Bytes(ciphertext),
        ),
        (
            CborValue::Text("compressed".to_owned()),
            CborValue::Bool(compress),
        ),
        (
            CborValue::Text("ephemeralPublicKey".to_owned()),
            CborValue::Bytes(eph_pub.to_vec()),
        ),
    ]);
    let encoded = cbor::encode(&envelope).map_err(|_| CryptoError::Envelope("encode failed"))?;
    Ok((encoded, keys, eph_pub))
}

pub fn open_v2_response_envelope(
    cbor_body: &[u8],
    keys: &FfV2Keys,
    aad: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let envelope = cbor::decode(cbor_body).map_err(|_| CryptoError::Envelope("invalid cbor"))?;
    let nonce_slice = envelope
        .map_get("nonce")
        .and_then(CborValue::as_bytes)
        .ok_or(CryptoError::Envelope("missing nonce"))?;
    if nonce_slice.len() != 24 {
        return Err(CryptoError::Envelope("nonce must be 24 bytes"));
    }
    let mut nonce = [0u8; 24];
    nonce.copy_from_slice(nonce_slice);
    let ciphertext = envelope
        .map_get("ciphertext")
        .and_then(CborValue::as_bytes)
        .ok_or(CryptoError::Envelope("missing ciphertext"))?;
    let compressed = envelope
        .map_get("compressed")
        .and_then(CborValue::as_bool)
        .unwrap_or(false);

    let plaintext = match xchacha20_poly1305_decrypt(&keys.resp_enc_key, &nonce, ciphertext, aad) {
        Ok(pt) => pt,
        Err(_) if keys.resp_enc_key != keys.req_enc_key => {
            xchacha20_poly1305_decrypt(&keys.req_enc_key, &nonce, ciphertext, aad)?
        }
        Err(error) => return Err(error),
    };

    if compressed {
        zlib_decompress_bounded(&plaintext)
    } else {
        Ok(plaintext)
    }
}

/// Server-side helper used in tests and mock servers to decrypt a v2 request envelope.
pub fn open_v2_request_envelope_for_server(
    cbor_body: &[u8],
    server_private_key: &[u8; 32],
    salt: &[u8],
    info: &[u8],
    aad: &[u8],
) -> Result<(Vec<u8>, FfV2Keys), CryptoError> {
    let envelope = cbor::decode(cbor_body).map_err(|_| CryptoError::Envelope("invalid cbor"))?;
    let eph_slice = envelope
        .map_get("ephemeralPublicKey")
        .and_then(CborValue::as_bytes)
        .ok_or(CryptoError::Envelope("missing ephemeralPublicKey"))?;
    let nonce_slice = envelope
        .map_get("nonce")
        .and_then(CborValue::as_bytes)
        .ok_or(CryptoError::Envelope("missing nonce"))?;
    let ciphertext = envelope
        .map_get("ciphertext")
        .and_then(CborValue::as_bytes)
        .ok_or(CryptoError::Envelope("missing ciphertext"))?;
    let compressed = envelope
        .map_get("compressed")
        .and_then(CborValue::as_bool)
        .unwrap_or(false);
    if eph_slice.len() != 32 || nonce_slice.len() != 24 {
        return Err(CryptoError::Envelope("invalid key or nonce length"));
    }
    let mut eph_pub = [0u8; 32];
    eph_pub.copy_from_slice(eph_slice);
    let mut nonce = [0u8; 24];
    nonce.copy_from_slice(nonce_slice);

    let shared = x25519(server_private_key, &eph_pub);
    let keys = derive_v2_directional_keys(&shared, salt, info);
    let plaintext = xchacha20_poly1305_decrypt(&keys.req_enc_key, &nonce, ciphertext, aad)?;
    let output = if compressed {
        zlib_decompress_bounded(&plaintext)?
    } else {
        plaintext
    };
    Ok((output, keys))
}

/// Server-side helper used in tests and mock servers to seal a v2 response envelope.
pub fn seal_v2_response_envelope_for_server(
    plaintext: &[u8],
    keys: &FfV2Keys,
    key_id: &str,
    compress: bool,
    aad: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let mut nonce = [0u8; 24];
    OsRng.fill_bytes(&mut nonce);
    let payload = if compress {
        zlib_compress(plaintext)?
    } else {
        plaintext.to_vec()
    };
    let ciphertext = xchacha20_poly1305_encrypt(&keys.resp_enc_key, &nonce, &payload, aad);
    let envelope = CborValue::Map(vec![
        (CborValue::Text("version".to_owned()), CborValue::Int(2)),
        (
            CborValue::Text("eKeyId".to_owned()),
            CborValue::Text(key_id.to_owned()),
        ),
        (
            CborValue::Text("nonce".to_owned()),
            CborValue::Bytes(nonce.to_vec()),
        ),
        (
            CborValue::Text("ciphertext".to_owned()),
            CborValue::Bytes(ciphertext),
        ),
        (
            CborValue::Text("compressed".to_owned()),
            CborValue::Bool(compress),
        ),
    ]);
    cbor::encode(&envelope).map_err(|_| CryptoError::Envelope("encode failed"))
}
