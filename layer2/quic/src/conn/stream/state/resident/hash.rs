use o3::{base::num::bounded, depot::map};

pub(in crate::conn) struct Hash;

impl map::Hasher<bounded::U64<0, { u64::MAX >> 2 }>> for Hash {
    fn hash(&self, &id: &bounded::U64<0, { u64::MAX >> 2 }>) -> u64 {
        id.get()
    }
}
