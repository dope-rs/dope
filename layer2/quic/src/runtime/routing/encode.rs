use dope_sys::io::socket::route::selector::PrefixPlan;

use crate::{
    runtime::routing::{
        CONNECTION_ID_LEN, Classic, Direct, ENTROPY_LEN, PREFIX, PeerRoute, Routed, Sealed, Shard,
        SingleRoute, lb,
    },
    wire::packet::cid,
};

pub trait Encode: Sealed {
    const LEN: usize;

    fn encode(&self, entropy: [u8; 8], tail: [u8; 8]) -> cid::Id;

    fn framing(&self) -> Option<PrefixPlan> {
        None
    }

    fn home(&self) -> Option<Shard> {
        None
    }

    fn retry_scope(&self) -> Option<u8> {
        None
    }

    fn is_home(&self, _: cid::Ref<'_>) -> bool {
        true
    }
}

impl<T: PeerRoute> Encode for T {
    const LEN: usize = T::CONNECTION_ID_LEN;

    fn encode(&self, entropy: [u8; 8], _: [u8; 8]) -> cid::Id {
        self.issue(entropy)
    }
}

impl Encode for SingleRoute {
    const LEN: usize = ENTROPY_LEN;

    fn encode(&self, entropy: [u8; 8], _: [u8; 8]) -> cid::Id {
        cid::Id::from_array(entropy)
    }

    fn framing(&self) -> Option<PrefixPlan> {
        Some(PREFIX)
    }
}

impl Encode for Routed<Direct> {
    const LEN: usize = ENTROPY_LEN;

    fn encode(&self, entropy: [u8; 8], _: [u8; 8]) -> cid::Id {
        cid::Id::from_array(entropy)
    }

    fn home(&self) -> Option<Shard> {
        Some(self.shard)
    }

    fn retry_scope(&self) -> Option<u8> {
        Some(self.shard.index())
    }
}

impl Encode for Routed<Direct, Classic> {
    const LEN: usize = CONNECTION_ID_LEN;

    fn encode(&self, entropy: [u8; 8], _: [u8; 8]) -> cid::Id {
        self.shard.issue(entropy)
    }

    fn framing(&self) -> Option<PrefixPlan> {
        self.prefix
    }

    fn home(&self) -> Option<Shard> {
        Some(self.shard)
    }

    fn is_home(&self, id: cid::Ref<'_>) -> bool {
        Shard::from_bytes::<false>(id.into_slice()) == Some(self.shard)
    }
}

impl Encode for Routed<Direct, lb::Cipher> {
    const LEN: usize = lb::CID_LEN;

    fn encode(&self, entropy: [u8; 8], tail: [u8; 8]) -> cid::Id {
        self.code.issue(self.shard, entropy, tail)
    }

    fn framing(&self) -> Option<PrefixPlan> {
        self.prefix
    }

    fn home(&self) -> Option<Shard> {
        Some(self.shard)
    }

    fn is_home(&self, id: cid::Ref<'_>) -> bool {
        self.code.shard(id.into_slice()) == Some(self.shard)
    }
}

impl Encode for (Shard, &lb::Cipher) {
    const LEN: usize = lb::CID_LEN;

    fn encode(&self, entropy: [u8; 8], tail: [u8; 8]) -> cid::Id {
        self.1.issue(self.0, entropy, tail)
    }
}
