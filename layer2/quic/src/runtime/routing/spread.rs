use o3::{alloc, mem::Rejected};

use crate::{
    proto::{epoch, path::Peer},
    runtime::routing::{Count, Placement, Sealed, Shard, count},
    runtime::{endpoint::sealed::Storage, mux::router::Image},
    security::secrets,
    wire::packet::cid,
};

const RECENT: usize = 32;

struct Attempt {
    peer: Peer,
    odcid: cid::Id,
    scid: cid::Id,
    expiry: u64,
    image: Image,
}

pub struct Spread {
    secret: secrets::Retry,
    workers: Option<Count>,
}

impl Sealed for Spread {}

impl Placement for Spread {
    fn seed(&self, shard: Shard) -> Self {
        let zero = shard == Shard::from(count::Index::ZERO);
        let workers = if zero { self.workers } else { None };
        Self {
            secret: self.secret.clone(),
            workers,
        }
    }

    fn steered(mut self, count: Option<Count>) -> Self {
        self.workers = count;
        self
    }
}

impl Spread {
    pub const fn new(secret: [u8; 32]) -> Self {
        Self {
            secret: secrets::Retry::new(secret),
            workers: None,
        }
    }
}

pub(in crate::runtime) struct Dispatch {
    secret: secrets::Retry,
    wheel: Option<Box<Wheel>>,
}

pub(in crate::runtime) enum Pin<'a> {
    Home,
    Open(&'a mut Wheel),
}

pub(in crate::runtime) struct Wheel {
    home: Shard,
    count: Count,
    cursor: count::Index,
    recent: [Option<Attempt>; RECENT],
}

impl Dispatch {
    pub(in crate::runtime) fn try_new(
        spread: Spread,
        home: Shard,
    ) -> Result<Self, alloc::Exhausted> {
        let wheel = match spread.workers {
            Some(count) => Some(alloc::Global.try_box(Wheel {
                home,
                count,
                cursor: count::Index::ZERO,
                recent: [const { None }; RECENT],
            })?),
            None => None,
        };
        Ok(Self {
            secret: spread.secret,
            wheel,
        })
    }

    pub(crate) const fn secret(&self) -> &secrets::Retry {
        &self.secret
    }

    pub(in crate::runtime) fn pin(&mut self, dcid: cid::Ref<'_>) -> (&secrets::Retry, Pin<'_>) {
        let pin = match self.wheel.as_deref_mut() {
            Some(wheel) if !wheel.home.is_home(dcid) => Pin::Open(wheel),
            _ => Pin::Home,
        };
        (&self.secret, pin)
    }
}

impl Wheel {
    pub(in crate::runtime) fn place<'wire>(
        &mut self,
        secret: &secrets::Retry,
        peer: &'wire Peer,
        (odcid, scid): (cid::Ref<'wire>, cid::Ref<'wire>),
        seen: &epoch::Observed<'_>,
        address: Option<secrets::Validated>,
        outgoing: &mut Storage,
    ) -> Placed<'_, 'wire> {
        let key = secret.attempt(peer, odcid);
        let slot = &mut self.recent[key as usize % RECENT];
        if let Some(attempt) = slot
            && attempt.odcid.as_ref_id() == odcid
            && attempt.scid.as_ref_id() == scid
            && attempt.peer == *peer
            && seen.unix_seconds() < attempt.expiry
        {
            return Placed::Repeat(attempt.image.replay(outgoing, peer));
        }
        let shard = Shard::from(self.cursor);
        let turn = Turn {
            next: self.count.0.after(self.cursor),
            cursor: &mut self.cursor,
        };
        let away = (shard != self.home).then_some(shard);
        if let (None, Some(valid)) = (away, address) {
            return Placed::Home(valid, turn);
        }
        Placed::Retry(Offer {
            away,
            turn,
            slot,
            peer,
            odcid,
            scid,
        })
    }
}

pub(crate) struct Turn<'spread> {
    cursor: &'spread mut count::Index,
    next: count::Index,
}

impl Turn<'_> {
    pub(crate) fn spend(self) {
        *self.cursor = self.next;
    }
}

pub(crate) struct Offer<'spread, 'wire> {
    pub(in crate::runtime) away: Option<Shard>,
    turn: Turn<'spread>,
    slot: &'spread mut Option<Attempt>,
    peer: &'wire Peer,
    odcid: cid::Ref<'wire>,
    scid: cid::Ref<'wire>,
}

impl<'spread> Offer<'spread, '_> {
    pub(in crate::runtime) fn stage(
        self,
        expiry: epoch::TokenExpiry<'_>,
        image: Image,
    ) -> Turn<'spread> {
        *self.slot = Some(Attempt {
            peer: *self.peer,
            odcid: self.odcid.into_owned(),
            scid: self.scid.into_owned(),
            expiry: expiry.unix_seconds(),
            image,
        });
        self.turn
    }
}

pub(in crate::runtime) enum Placed<'spread, 'wire> {
    Home(secrets::Validated, Turn<'spread>),
    Repeat(Result<(), Rejected<usize, alloc::Error>>),
    Retry(Offer<'spread, 'wire>),
}
