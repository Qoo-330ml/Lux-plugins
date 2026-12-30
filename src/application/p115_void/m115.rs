//! Pure-Rust M115 RSA-1024 (`e = 0x10001`) + XOR cipher for 115 download URL APIs.
//!
//! Zero external bigint crates required; verified bit-for-bit against the canonical M115 test
//! vector.

use std::sync::OnceLock;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rand_core::{OsRng, RngCore as _};

pub type Key = [u8; 16];

const KEY_LEN: usize = 128;

const RSA_N_HEX: &str = concat!(
    "8686980c0f5a24c4b9d43020cd2c22703ff3f450756529058b1cf88f09b86021",
    "36477198a6e2683149659bd122c33592fdb5ad47944ad1ea4d36c6b172aad633",
    "8c3bb6ac6227502d010993ac967d1aef00f0c8e038de2e4d3bc2ec368af2e9f1",
    "0a6f1eda4f7262f136420c07c331b871bf139f74f3010e3c4fe57df3afb71683"
);

const XOR_KEY_SEED: [u8; 144] = [
    0xf0, 0xe5, 0x69, 0xae, 0xbf, 0xdc, 0xbf, 0x8a, 0x1a, 0x45, 0xe8, 0xbe, 0x7d, 0xa6, 0x73, 0xb8,
    0xde, 0x8f, 0xe7, 0xc4, 0x45, 0xda, 0x86, 0xc4, 0x9b, 0x64, 0x8b, 0x14, 0x6a, 0xb4, 0xf1, 0xaa,
    0x38, 0x01, 0x35, 0x9e, 0x26, 0x69, 0x2c, 0x86, 0x00, 0x6b, 0x4f, 0xa5, 0x36, 0x34, 0x62, 0xa6,
    0x2a, 0x96, 0x68, 0x18, 0xf2, 0x4a, 0xfd, 0xbd, 0x6b, 0x97, 0x8f, 0x4d, 0x8f, 0x89, 0x13, 0xb7,
    0x6c, 0x8e, 0x93, 0xed, 0x0e, 0x0d, 0x48, 0x3e, 0xd7, 0x2f, 0x88, 0xd8, 0xfe, 0xfe, 0x7e, 0x86,
    0x50, 0x95, 0x4f, 0xd1, 0xeb, 0x83, 0x26, 0x34, 0xdb, 0x66, 0x7b, 0x9c, 0x7e, 0x9d, 0x7a, 0x81,
    0x32, 0xea, 0xb6, 0x33, 0xde, 0x3a, 0xa9, 0x59, 0x34, 0x66, 0x3b, 0xaa, 0xba, 0x81, 0x60, 0x48,
    0xb9, 0xd5, 0x81, 0x9c, 0xf8, 0x6c, 0x84, 0x77, 0xff, 0x54, 0x78, 0x26, 0x5f, 0xbe, 0xe8, 0x1e,
    0x36, 0x9f, 0x34, 0x80, 0x5c, 0x45, 0x2c, 0x9b, 0x76, 0xd5, 0x1b, 0x8f, 0xcc, 0xc3, 0xb8, 0xf5,
];

const XOR_CLIENT_KEY: [u8; 12] = [
    0x78, 0x06, 0xad, 0x4c, 0x33, 0x86, 0x5d, 0x18, 0x4c, 0x01, 0x3f, 0x46,
];

/// Fixed-width 1024-bit unsigned integer stored as 16 little-endian `u64` limbs.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct BigU1024([u64; 16]);

impl BigU1024 {
    fn from_be_bytes(bytes: &[u8]) -> Self {
        let mut padded = [0u8; KEY_LEN];
        let take = bytes.len().min(KEY_LEN);
        let src = &bytes[bytes.len() - take..];
        padded[KEY_LEN - take..].copy_from_slice(src);
        let mut limbs = [0u64; 16];
        for (i, limb) in limbs.iter_mut().enumerate() {
            let offset = KEY_LEN - (i + 1) * 8;
            *limb = u64::from_be_bytes([
                padded[offset],
                padded[offset + 1],
                padded[offset + 2],
                padded[offset + 3],
                padded[offset + 4],
                padded[offset + 5],
                padded[offset + 6],
                padded[offset + 7],
            ]);
        }
        Self(limbs)
    }

    fn from_hex_1024(hex: &str) -> Self {
        let mut bytes = [0u8; KEY_LEN];
        let raw = hex.as_bytes();
        for (i, out) in bytes.iter_mut().enumerate() {
            let hi = hex_nibble(raw.get(i * 2).copied().unwrap_or(b'0'));
            let lo = hex_nibble(raw.get(i * 2 + 1).copied().unwrap_or(b'0'));
            *out = (hi << 4) | lo;
        }
        Self::from_be_bytes(&bytes)
    }

    fn to_be_bytes_128(self) -> [u8; KEY_LEN] {
        let mut out = [0u8; KEY_LEN];
        for (i, limb) in self.0.iter().enumerate() {
            let offset = KEY_LEN - (i + 1) * 8;
            out[offset..offset + 8].copy_from_slice(&limb.to_be_bytes());
        }
        out
    }

    fn to_be_bytes_trimmed(self) -> Vec<u8> {
        let bytes = self.to_be_bytes_128();
        let first_nz = bytes.iter().position(|&b| b != 0);
        match first_nz {
            Some(pos) => bytes[pos..].to_vec(),
            None => vec![0],
        }
    }

    fn mul_mod(self, rhs: Self, modulus: Self) -> Self {
        let mut prod = [0u64; 32];
        for i in 0..16 {
            let a = u128::from(self.0[i]);
            if a == 0 {
                continue;
            }
            let mut carry = 0u128;
            for j in 0..16 {
                let acc = u128::from(prod[i + j]) + a * u128::from(rhs.0[j]) + carry;
                prod[i + j] = acc as u64;
                carry = acc >> 64;
            }
            prod[i + 16] = prod[i + 16].wrapping_add(carry as u64);
        }

        let Some(top_limb) = (0..32).rev().find(|&idx| prod[idx] != 0) else {
            return Self::default();
        };
        let top_bit = top_limb * 64 + (63 - prod[top_limb].leading_zeros() as usize);

        let mut mod_ext = [0u64; 17];
        mod_ext[..16].copy_from_slice(&modulus.0);
        let mut rem = [0u64; 17];

        for bit in (0..=top_bit).rev() {
            shl1_17(&mut rem);
            rem[0] |= (prod[bit / 64] >> (bit % 64)) & 1;
            if gte_17(&rem, &mod_ext) {
                sub_in_place_17(&mut rem, &mod_ext);
            }
        }

        let mut out = [0u64; 16];
        out.copy_from_slice(&rem[..16]);
        Self(out)
    }

    /// Computes `self^(0x10001) mod modulus` via 16 modular squarings and 1 modular multiply.
    fn pow_e65537_mod(self, modulus: Self) -> Self {
        let base = self.reduce_once(modulus);
        let mut acc = base;
        for _ in 0..16 {
            acc = acc.mul_mod(acc, modulus);
        }
        acc.mul_mod(base, modulus)
    }

    fn reduce_once(self, modulus: Self) -> Self {
        let mut a = [0u64; 17];
        let mut m = [0u64; 17];
        a[..16].copy_from_slice(&self.0);
        m[..16].copy_from_slice(&modulus.0);
        if gte_17(&a, &m) {
            sub_in_place_17(&mut a, &m);
        }
        let mut out = [0u64; 16];
        out.copy_from_slice(&a[..16]);
        Self(out)
    }
}

fn hex_nibble(b: u8) -> u8 {
    match b {
        b'0'..=b'9' => b - b'0',
        b'a'..=b'f' => b - b'a' + 10,
        b'A'..=b'F' => b - b'A' + 10,
        _ => 0,
    }
}

fn shl1_17(limbs: &mut [u64; 17]) {
    let mut carry = 0u64;
    for limb in limbs.iter_mut() {
        let next_carry = *limb >> 63;
        *limb = (*limb << 1) | carry;
        carry = next_carry;
    }
}

fn gte_17(a: &[u64; 17], b: &[u64; 17]) -> bool {
    for i in (0..17).rev() {
        if a[i] != b[i] {
            return a[i] > b[i];
        }
    }
    true
}

fn sub_in_place_17(a: &mut [u64; 17], b: &[u64; 17]) {
    let mut borrow = 0u64;
    for i in 0..17 {
        let (d1, b1) = a[i].overflowing_sub(b[i]);
        let (d2, b2) = d1.overflowing_sub(borrow);
        a[i] = d2;
        borrow = u64::from(b1 || b2);
    }
}

fn rsa_modulus() -> BigU1024 {
    static MODULUS: OnceLock<BigU1024> = OnceLock::new();
    *MODULUS.get_or_init(|| BigU1024::from_hex_1024(RSA_N_HEX))
}

pub fn generate_key() -> Key {
    let mut key = [0u8; 16];
    OsRng.fill_bytes(&mut key);
    key
}

pub fn xor_derive_key(seed: &[u8], size: usize) -> Vec<u8> {
    let mut key = vec![0u8; size];
    for i in 0..size {
        let added = seed[i].wrapping_add(XOR_KEY_SEED[size * i]);
        key[i] = added ^ XOR_KEY_SEED[size * (size - i - 1)];
    }
    key
}

pub fn xor_transform(data: &mut [u8], key: &[u8]) {
    let data_size = data.len();
    let key_size = key.len();
    if key_size == 0 {
        return;
    }
    let m = data_size % 4;
    for i in 0..m {
        data[i] ^= key[i % key_size];
    }
    for i in m..data_size {
        data[i] ^= key[(i - m) % key_size];
    }
}

/// Encodes plaintext payload for `proapi.115.com/app/chrome/downurl`.
pub fn encode(input: &[u8], key: Key) -> String {
    let mut buf = Vec::with_capacity(16 + input.len());
    buf.extend_from_slice(&key);
    buf.extend_from_slice(input);

    let derived = xor_derive_key(&key, 4);
    xor_transform(&mut buf[16..], &derived);
    buf[16..].reverse();
    xor_transform(&mut buf[16..], &XOR_CLIENT_KEY);

    let encrypted = rsa_encrypt(&buf);
    STANDARD.encode(encrypted)
}

/// Decodes response payload from `proapi.115.com/app/chrome/downurl` using the request `Key`.
pub fn decode(input: &str, key: Key) -> Result<Vec<u8>, String> {
    let raw = STANDARD
        .decode(input.trim())
        .map_err(|err| format!("m115 base64 decode failed: {err}"))?;
    let decrypted = rsa_decrypt(&raw);
    if decrypted.len() < 16 {
        return Err(format!(
            "m115 decrypted payload too short: {} bytes",
            decrypted.len()
        ));
    }
    let mut output = decrypted[16..].to_vec();
    let server_key = xor_derive_key(&decrypted[..16], 12);
    xor_transform(&mut output, &server_key);
    output.reverse();
    let client_derived = xor_derive_key(&key, 4);
    xor_transform(&mut output, &client_derived);
    Ok(output)
}

pub fn rsa_encrypt(input: &[u8]) -> Vec<u8> {
    let modulus = rsa_modulus();
    let max_slice = KEY_LEN - 11;
    let mut out = Vec::with_capacity(input.len().div_ceil(max_slice) * KEY_LEN);

    for chunk in input.chunks(max_slice) {
        let pad_size = KEY_LEN - chunk.len() - 3;
        let mut buf = [0u8; KEY_LEN];
        buf[0] = 0;
        buf[1] = 2;
        let mut rand_pad = vec![0u8; pad_size];
        OsRng.fill_bytes(&mut rand_pad);
        for (i, b) in rand_pad.into_iter().enumerate() {
            buf[2 + i] = (b % 0xff) + 0x01;
        }
        buf[pad_size + 2] = 0;
        buf[pad_size + 3..].copy_from_slice(chunk);

        let msg = BigU1024::from_be_bytes(&buf);
        let ret = msg.pow_e65537_mod(modulus).to_be_bytes_128();
        out.extend_from_slice(&ret);
    }
    out
}

pub fn rsa_decrypt(input: &[u8]) -> Vec<u8> {
    let modulus = rsa_modulus();
    let mut out = Vec::new();
    for chunk in input.chunks(KEY_LEN) {
        let msg = BigU1024::from_be_bytes(chunk);
        let ret = msg.pow_e65537_mod(modulus).to_be_bytes_trimmed();
        for (i, &b) in ret.iter().enumerate() {
            if b == 0 && i != 0 {
                out.extend_from_slice(&ret[i + 1..]);
                break;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to_hex(bytes: &[u8]) -> String {
        let mut out = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{b:02x}");
        }
        out
    }

    #[test]
    fn xor_roundtrip_is_exact() {
        let key: Key = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let payload = br#"{"pickcode":"abc1234567890"}"#;
        let mut buf = payload.to_vec();
        let d4 = xor_derive_key(&key, 4);
        xor_transform(&mut buf, &d4);
        buf.reverse();
        xor_transform(&mut buf, &XOR_CLIENT_KEY);
        xor_transform(&mut buf, &XOR_CLIENT_KEY);
        buf.reverse();
        xor_transform(&mut buf, &d4);
        assert_eq!(buf, payload);
    }

    #[test]
    fn rsa_encode_produces_128_byte_block() {
        let key = generate_key();
        let encoded = encode(br#"{"pickcode":"test12345"}"#, key);
        let raw = STANDARD.decode(&encoded).expect("valid base64");
        assert_eq!(raw.len(), 128);
    }

    #[test]
    fn matches_canonical_go_m115_decode_vector_bit_for_bit() {
        let key: Key = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let input_b64 = "IsfsETZbgKXK7xQ5XoOozfIXPGGGq9D1Gj9kia7T+B1CZ4yx1vsgRWqPtNn+I0htkrfcASZLcJW63wQpTnOYveIHLFF2m8DlCi9UeZ7D6A0yV3yhxusQNVp/pMnuEzhdgqfM8RY7YIWqz/QZPmOIrdL3HEFmi7DV+h9EaY6z2P0=";
        let expected_hex = "fd5db97b29f688be1596bd82523bd976bf72cb85590865ecc380cbe44dc91fcc182103b6b6c8c4dbaced4c97c5beb9a74d19515807a36a99207f36e18f598399fca0170625d816d67d15621caa6c9ffc9a9cd39b93f497fdd74a2160af538c28e85a";
        let decoded = decode(input_b64, key).expect("decode vector");
        assert_eq!(to_hex(&decoded), expected_hex);
    }
}
