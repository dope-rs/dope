use std::ops::ControlFlow;

use aws_lc_rs::cipher::{DecryptingKey, DecryptionContext, EncryptingKey};
use o3::{alloc::tail, base::marker::ThreadBound};

use crate::runtime::routing::lb::{CID_LEN, CONFIGS, Error, Key};
use crate::{runtime::routing::Shard, wire::packet::cid};

struct Active {
    encoder: EncryptingKey,
    slots: [u8; CONFIGS + 1],
    prefix: u8,
}

pub struct Cipher {
    keys: tail::raw::Block<Active, DecryptingKey>,
    _bound: ThreadBound,
}

impl Cipher {
    pub fn try_new(key: &Key) -> Result<Self, Error> {
        let storage = tail::Plan::try_new(usize::from(key.len.get()))
            .map_err(Error::Layout)?
            .try_allocate()?;
        let mut fill = storage.fill(Active {
            encoder: EncryptingKey::ecb(key.unbound(0)?).map_err(Error::Key)?,
            slots: key.slots,
            prefix: key.active.get() << 5,
        });
        let keys = loop {
            let vacant = match fill.next() {
                ControlFlow::Break(keys) => break keys,
                ControlFlow::Continue(vacant) => vacant,
            };
            let decoder = DecryptingKey::ecb(key.unbound(vacant.index())?).map_err(Error::Key)?;
            fill = vacant.insert(decoder);
        };
        Ok(Self {
            keys,
            _bound: ThreadBound::NEW,
        })
    }

    pub fn issue(&self, shard: Shard, entropy: [u8; 8], tail: [u8; 8]) -> cid::Id {
        let active = tail::raw::View::new(&self.keys).header();
        let mut bytes = [0; CID_LEN];
        bytes[0] = active.prefix | (tail[6] & 0x1f);
        bytes[2] = shard.index();
        bytes[3..11].copy_from_slice(&entropy);
        bytes[11..].copy_from_slice(&tail[..6]);
        if active.encoder.encrypt(&mut bytes[1..]).is_err() {
            unreachable!("encrypt")
        }
        cid::Id::from_array(bytes)
    }

    pub fn shard(&self, bytes: &[u8]) -> Option<Shard> {
        let [first, block @ ..] = <&[u8; CID_LEN]>::try_from(bytes).ok()?;
        let keys = tail::raw::View::new(&self.keys);
        let slot = keys.header().slots[usize::from(first >> 5)];
        let decoder = keys.as_slice().get(usize::from(slot))?;
        let mut block = *block;
        if decoder
            .decrypt(&mut block, DecryptionContext::None)
            .is_err()
        {
            unreachable!("decrypt")
        }
        (block[0] == 0).then_some(Shard::from_index(block[1]))
    }
}
