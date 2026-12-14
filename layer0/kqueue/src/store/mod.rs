pub mod buffer;
pub mod change;
pub mod done;
pub(crate) mod permit;
pub mod record;
pub mod table;

pub(crate) fn hash(key: usize) -> u64 {
    let folded = key ^ (key >> 24);
    folded.wrapping_mul(0x9E37_79B9_7F4A_7C15usize) as u64
}
