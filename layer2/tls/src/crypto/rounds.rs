use crate::crypto::{self, sealed::digest};
use o3::proof::{range, region};
use std::num;

/// PBKDF2 after its first round, run in steps
pub struct Rounds {
    block: zeroize::Zeroizing<digest::Bytes>,
    output: zeroize::Zeroizing<digest::Bytes>,
    left: u32,
    _bound: region::Inborn,
}

impl Rounds {
    pub fn new<const MIN: u64, const MAX: u64>(
        first: &zeroize::Zeroizing<digest::Bytes>,
        count: range::Fitted<num::NonZeroU32, range::Between<MIN, MAX>>,
    ) -> Self {
        const { assert!(MAX <= 100_000) }
        Self {
            block: first.clone(),
            output: first.clone(),
            left: count.get().get() - 1,
            _bound: region::Inborn::NEW,
        }
    }

    pub fn advance(
        &mut self,
        key: &crypto::Key,
        budget: num::NonZero<u32>,
    ) -> Option<&digest::Bytes> {
        use crate::crypto::Slot;
        let Some(left) = num::NonZero::new(self.left) else {
            return Some(&self.output);
        };
        let mut rounds = left.min(budget).get();
        self.left = left.get() - rounds;
        let mut slot = Slot::EMPTY;
        let mut mac = key.start(&mut slot);
        loop {
            use std::iter::zip;
            mac.update(self.block.as_ref());
            let done = mac.write(&mut self.block);
            for (output, byte) in zip(self.output.as_mut(), self.block.as_ref()) {
                *output ^= byte;
            }
            rounds -= 1;
            if rounds == 0 {
                break;
            }
            mac = done.restart();
        }
        (self.left == 0).then_some(&self.output)
    }
}

impl zeroize::Zeroize for Rounds {
    fn zeroize(&mut self) {
        self.block.zeroize();
        self.output.zeroize();
        self.left.zeroize();
    }
}
