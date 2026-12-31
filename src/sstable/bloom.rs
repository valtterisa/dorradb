//! Bloom filter: answers "definitely not here" without touching the disk.

const BITS_PER_KEY: usize = 10;
const PROBES: u32 = 7; // best for 10 bits per key; about 1% false positives

/// The hash is part of the file format, so it must never change.
pub fn hash(key: &[u8]) -> u64 {
    const M: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut h = (key.len() as u64).wrapping_mul(M);
    for chunk in key.chunks(8) {
        let mut word = [0; 8];
        word[..chunk.len()].copy_from_slice(chunk);
        h = (h ^ u64::from_le_bytes(word)).wrapping_mul(M);
        h ^= h >> 32;
    }
    h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h ^ (h >> 29)
}

/// Bit positions for one key, by double hashing.
fn probes(hash: u64, bits: u64) -> impl Iterator<Item = usize> {
    let step = hash.rotate_left(32) | 1;
    (0..PROBES as u64).map(move |i| (hash.wrapping_add(i.wrapping_mul(step)) % bits) as usize)
}

pub fn build(hashes: &[u64]) -> Vec<u8> {
    let mut filter = vec![0; (hashes.len() * BITS_PER_KEY).div_ceil(8).max(8)];
    let bits = filter.len() as u64 * 8;
    for &h in hashes {
        for bit in probes(h, bits) {
            filter[bit / 8] |= 1 << (bit % 8);
        }
    }
    filter
}

pub fn may_contain(filter: &[u8], hash: u64) -> bool {
    let bits = filter.len() as u64 * 8;
    bits == 0 || probes(hash, bits).all(|bit| filter[bit / 8] & (1 << (bit % 8)) != 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_false_negatives_and_few_false_positives() {
        let key = |i: u32| format!("user:{i:08}").into_bytes();
        let filter = build(&(0..10_000).map(|i| hash(&key(i))).collect::<Vec<_>>());
        assert!((0..10_000).all(|i| may_contain(&filter, hash(&key(i)))));
        let wrong = (10_000..110_000)
            .filter(|&i| may_contain(&filter, hash(&key(i))))
            .count();
        assert!(wrong < 1500, "{wrong} false positives in 100000");
    }
}
