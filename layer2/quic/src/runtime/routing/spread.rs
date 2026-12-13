use dope::core::io::datagram;
use o3::{alloc, mem::Rejected};

use crate::{
    proto::{epoch, path::Peer},
    runtime::routing::{Count, Placement, Plain, Sealed, Shard, Steering, count, matches_peer},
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
            secret: secrets::Retry(self.secret.0),
            workers,
        }
    }

    fn steered(mut self, count: Count) -> Self {
        self.workers = Some(count);
        self
    }
}

impl Steering for Spread {
    type Place = Self;
    type Code = Plain;

    fn setup(mut self, count: Count) -> (Self, impl datagram::Steering) {
        self.workers = None;
        (self, count.0)
    }
}

impl Spread {
    pub const fn new(secret: [u8; 32]) -> Self {
        Self {
            secret: secrets::Retry(secret),
            workers: None,
        }
    }
}

pub(in crate::runtime) struct Dispatch {
    secret: secrets::Retry,
    home: Shard,
    wheel: Option<Box<Wheel>>,
}

struct Wheel {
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
                count,
                cursor: count::Index::ZERO,
                recent: [const { None }; RECENT],
            })?),
            None => None,
        };
        Ok(Self {
            secret: spread.secret,
            home,
            wheel,
        })
    }

    pub(crate) const fn secret(&self) -> &secrets::Retry {
        &self.secret
    }

    pub(in crate::runtime) fn place<'wire>(
        &mut self,
        peer: &'wire Peer,
        (odcid, scid): (cid::Ref<'wire>, cid::Ref<'wire>),
        seen: &epoch::Observed<'_>,
        proof: Option<secrets::Proof>,
        vacant: bool,
        outgoing: &mut Storage,
    ) -> (&secrets::Retry, Placed<'_, 'wire>) {
        let home = self.home;
        let secret = &self.secret;
        let proof = match proof {
            Some(proof @ secrets::Proof::Retry(_)) => {
                return (secret, Placed::Home(proof, None));
            }
            Some(proof @ secrets::Proof::Address(_)) => Some(proof),
            None => None,
        };
        let wheel = match self.wheel.as_deref_mut() {
            Some(wheel) if !matches_peer(Some(home), odcid) => wheel,
            Some(_) | None => {
                if let Some(proof) = proof
                    && vacant
                {
                    return (secret, Placed::Home(proof, None));
                }
                return (secret, Placed::Away(home, None));
            }
        };
        let key = secret.attempt(peer, odcid);
        let slot = &mut wheel.recent[key as usize % RECENT];
        if let Some(attempt) = slot
            && attempt.odcid.as_ref_id() == odcid
            && attempt.scid.as_ref_id() == scid
            && attempt.peer == *peer
            && seen.unix_seconds() < attempt.expiry
        {
            return (secret, Placed::Repeat(attempt.image.replay(outgoing, peer)));
        }
        let shard = Shard::from(wheel.cursor);
        let turn = Turn {
            next: wheel.count.0.after(wheel.cursor),
            cursor: &mut wheel.cursor,
        };
        if let Some(proof) = proof
            && shard == home
            && vacant
        {
            return (secret, Placed::Home(proof, Some(turn)));
        }
        let offer = Offer {
            turn,
            slot,
            peer,
            odcid,
            scid,
        };
        (secret, Placed::Away(shard, Some(offer)))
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
    Home(secrets::Proof, Option<Turn<'spread>>),
    Repeat(Result<(), Rejected<usize, alloc::Error>>),
    Away(Shard, Option<Offer<'spread, 'wire>>),
}
