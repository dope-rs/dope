use o3::base::time;

use crate::{
    proto::{epoch, path::Peer},
    runtime::mux::router::Queued,
    runtime::routing::{Count, Sealed, Shard, count, matches_peer},
    security::secrets,
    wire::packet::cid,
};

const RECENT: usize = 32;

#[derive(Clone, Copy)]
struct Attempt {
    key: u64,
    expiry: time::Unix<time::Nanos>,
    cid: cid::Id,
}

#[derive(Clone)]
pub struct Spread {
    secret: secrets::Retry,
    cursor: count::Index,
    recent: [Option<Attempt>; RECENT],
}

impl Sealed for Spread {}

impl Spread {
    pub const fn new(secret: [u8; 32]) -> Self {
        Self {
            secret: secrets::Retry(secret),
            cursor: count::Index::ZERO,
            recent: [None; RECENT],
        }
    }

    pub(crate) const fn secret(&self) -> &secrets::Retry {
        &self.secret
    }

    pub(crate) fn place<'scope>(
        &mut self,
        (count, home): (Count, Shard),
        peer: &Peer,
        odcid: cid::Ref<'_>,
        seen: &epoch::Observed<'scope>,
        proof: Option<secrets::Proof>,
        vacant: bool,
    ) -> Result<(&secrets::Retry, Placed<'scope, '_>), time::Add> {
        let secret = &self.secret;
        let proof = match proof {
            Some(proof @ secrets::Proof::Retry(_)) => {
                return Ok((secret, Placed::Home(proof, None)));
            }
            Some(proof @ secrets::Proof::Address(_)) => Some(proof),
            None => None,
        };
        if matches_peer(Some(home), odcid) {
            if let Some(proof) = proof
                && vacant
            {
                return Ok((secret, Placed::Home(proof, None)));
            }
            let expiry = seen.expire(secrets::RETRY_TOKEN_TTL)?;
            return Ok((secret, Placed::Away(home, expiry, None)));
        }
        let key = secret.attempt(peer, odcid);
        let slot = &mut self.recent[key as usize % RECENT];
        if let Some(attempt) = slot
            && attempt.key == key
            && let Some(expiry) = seen.renew(attempt.expiry)
        {
            return Ok((secret, Placed::Repeat(attempt.cid, expiry)));
        }
        let shard = Shard::from(self.cursor);
        let turn = Turn {
            next: count.0.after(self.cursor),
            cursor: &mut self.cursor,
        };
        if let Some(proof) = proof
            && shard == home
            && vacant
        {
            return Ok((secret, Placed::Home(proof, Some(turn))));
        }
        let expiry = seen.expire(secrets::RETRY_TOKEN_TTL)?;
        let offer = Offer { turn, slot, key };
        Ok((secret, Placed::Away(shard, expiry, Some(offer))))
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

pub(crate) struct Offer<'spread> {
    turn: Turn<'spread>,
    slot: &'spread mut Option<Attempt>,
    key: u64,
}

impl Offer<'_> {
    pub(in crate::runtime) fn queued(
        self,
        cid: cid::Id,
        expiry: epoch::TokenExpiry<'_>,
        _: Queued,
    ) {
        *self.slot = Some(Attempt {
            key: self.key,
            expiry: expiry.instant(),
            cid,
        });
        self.turn.spend();
    }
}

pub(crate) enum Placed<'scope, 'spread> {
    Home(secrets::Proof, Option<Turn<'spread>>),
    Repeat(cid::Id, epoch::TokenExpiry<'scope>),
    Away(Shard, epoch::TokenExpiry<'scope>, Option<Offer<'spread>>),
}
