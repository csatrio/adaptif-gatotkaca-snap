//! A bitmap without locks: one bit for each worker's slot (which slots are in use, which workers sleep and can be claimed).

use std::sync::atomic::Ordering::SeqCst;

use crate::sync::AtomicU64;

/// One bit per slot. Every operation is a `SeqCst` read-modify-write: the sleeping bits take part
/// in the handshakes with the state word ([`crate::idle`]).
pub struct Bitmap {
    words: Box<[AtomicU64]>,
    bits: usize,
}

impl Bitmap {
    /// `bits` bits, all clear.
    pub fn new(bits: usize) -> Self {
        Self { words: (0..bits.div_ceil(64)).map(|_| AtomicU64::new(0)).collect(), bits }
    }

    /// Set bit `i`.
    #[inline]
    pub fn set(&self, i: usize) {
        self.words[i / 64].fetch_or(1 << (i % 64), SeqCst);
    }

    /// Clear bit `i`; whether this call cleared it (it was set).
    #[inline]
    pub fn clear(&self, i: usize) -> bool {
        let bit = 1 << (i % 64);
        self.words[i / 64].fetch_and(!bit, SeqCst) & bit != 0
    }

    /// Whether bit `i` is set.
    #[inline]
    pub fn is_set(&self, i: usize) -> bool {
        self.words[i / 64].load(SeqCst) & (1 << (i % 64)) != 0
    }

    /// Clear the lowest set bit, in one pass; its index. `None` if the pass found none (bits set
    /// meanwhile behind it are missed).
    pub fn take_lowest(&self) -> Option<usize> {
        for (w, word) in self.words.iter().enumerate() {
            let mut v = word.load(SeqCst);
            while v != 0 {
                let bit = 1 << v.trailing_zeros();
                let prev = word.fetch_and(!bit, SeqCst);
                if prev & bit != 0 {
                    return Some(w * 64 + bit.trailing_zeros() as usize);
                }
                // Taken by another thread meanwhile: look again at what is left.
                v = prev & !bit;
            }
        }
        None
    }

    /// Set the lowest clear bit, in one pass; its index. `None` if every bit was set.
    pub fn claim_clear(&self) -> Option<usize> {
        for (w, word) in self.words.iter().enumerate() {
            // Bits past `self.bits` in the last word stay out of reach.
            let valid = if (w + 1) * 64 <= self.bits { u64::MAX } else { (1u64 << (self.bits % 64)) - 1 };
            let mut v = word.load(SeqCst);
            while v & valid != valid {
                let bit = 1 << (!v & valid).trailing_zeros();
                let prev = word.fetch_or(bit, SeqCst);
                if prev & bit == 0 {
                    return Some(w * 64 + bit.trailing_zeros() as usize);
                }
                v = prev | bit;
            }
        }
        None
    }

    /// Clear every bit of word `w`; the bits that were set.
    #[inline]
    pub fn take_word(&self, w: usize) -> u64 {
        self.words[w].swap(0, SeqCst)
    }

    /// Words, for [`take_word`](Self::take_word).
    #[inline]
    pub fn word_count(&self) -> usize {
        self.words.len()
    }
}
