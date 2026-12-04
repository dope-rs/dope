use o3::{base::num::bounded, depot::map};

pub(in crate::conn::stream) struct Hash;

impl map::Hasher<bounded::U64<0, { u64::MAX >> 2 }>> for Hash {
    fn hash(&self, id: &bounded::U64<0, { u64::MAX >> 2 }>) -> u64 {
        let value = (id.get() ^ (id.get() >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }
}
