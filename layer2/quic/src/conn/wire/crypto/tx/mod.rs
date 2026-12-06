use crate::wire::varint;
pub(in crate::conn::wire) mod bytes;
mod commit;
mod sealed;
pub(in crate::conn) mod stores;
pub(in crate::conn) use crate::conn::wire::crypto::tx::sealed::tx::Tx;
use bytes::Crypto;

fn limit(room: usize, offset: u64) -> usize {
    let fixed = 1 + varint::VarInt::width(offset as usize);
    let mut data = room.saturating_sub(fixed + 1);
    loop {
        let next = room.saturating_sub(fixed + varint::VarInt::width(data));
        if next >= data {
            return data;
        }
        data = next;
    }
}
