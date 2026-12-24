use crate::{codec, packet};
use std::{iter, mem};

/// connection IDs we issued to the peer
#[derive(Debug)]
pub(crate) struct Own {
    first: packet::Id,
    index: codec::Varint,
    last: codec::Varint,
    spare: Option<packet::Id>,
    pair: bool,
}

/// the peer's connection IDs, and their stateless reset tokens
#[derive(Debug)]
pub(crate) struct Peer {
    now: Name,
    spare: Option<Name>,
    floor: u64,
}

#[derive(Debug)]
struct Name {
    index: codec::Varint,
    id: packet::Cid,
    token: Option<[u8; 16]>,
}

impl Own {
    pub(crate) fn new(first: packet::Id) -> Self {
        Self {
            first,
            index: codec::Varint::ZERO,
            last: codec::Varint::ZERO,
            spare: None,
            pair: false,
        }
    }

    pub(crate) const fn peer(&mut self, most: u64) {
        self.pair = most >= 2;
    }

    pub(crate) fn is_short(&self) -> bool {
        self.pair && self.spare.is_none() && self.last < codec::Varint::MAX
    }

    pub(crate) fn issue<'a>(&mut self, id: packet::Id, token: [u8; 16]) -> codec::Frame<'a> {
        self.last = codec::Varint::most(self.last.get() + 1);
        self.spare = Some(id);
        codec::Frame::Issue {
            index: self.last,
            prior: codec::Varint::ZERO,
            id: id.into(),
            token,
        }
    }

    pub(crate) fn retire(
        &mut self,
        index: codec::Varint,
        used: packet::Id,
    ) -> Result<Option<packet::Id>, codec::Code> {
        if index == self.index {
            if self.first == used {
                return Err(codec::Code::Protocol);
            }
            let next = self.spare.take().ok_or(codec::Code::Protocol)?;
            self.index = self.last;
            return Ok(Some(mem::replace(&mut self.first, next)));
        }
        if index > self.last {
            return Err(codec::Code::Protocol);
        }
        if index < self.last {
            return Ok(None);
        }
        if self.spare == Some(used) {
            return Err(codec::Code::Protocol);
        }
        Ok(self.spare.take())
    }

    pub(crate) fn first(&self) -> packet::Id {
        self.first
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = packet::Id> {
        iter::once(self.first).chain(self.spare)
    }
}

impl Peer {
    pub(crate) fn new(first: packet::Cid) -> Self {
        Self {
            now: Name {
                index: codec::Varint::ZERO,
                id: first,
                token: None,
            },
            spare: None,
            floor: 0,
        }
    }

    pub(crate) fn now(&self) -> &packet::Cid {
        &self.now.id
    }

    /// sets the reset token of the first ID
    pub(crate) fn arm(&mut self, token: [u8; 16]) {
        if self.now.index == codec::Varint::ZERO {
            self.now.token = Some(token);
        }
    }

    /// replaces our made-up ID with the one the peer chose
    pub(crate) fn adopt(&mut self, id: packet::Cid) {
        if self.now.index == codec::Varint::ZERO {
            self.now.id = id;
        }
    }

    /// adds an ID of the peer, returns the sequence numbers to retire
    pub(crate) fn take(
        &mut self,
        index: codec::Varint,
        prior: codec::Varint,
        id: packet::Cid,
        token: [u8; 16],
    ) -> Result<[Option<codec::Varint>; 3], codec::Code> {
        if self.now.id.as_ref().is_empty() {
            return Err(codec::Code::Protocol);
        }
        if prior > index || id.as_ref().is_empty() {
            return Err(codec::Code::Frame);
        }
        let mut known = false;
        for name in iter::once(&mut self.now).chain(&mut self.spare) {
            if name.index == index {
                if name.id != id || name.token.get_or_insert(token) != &token {
                    return Err(codec::Code::Protocol);
                }
                known = true;
                break;
            }
            if name.id == id {
                return Err(codec::Code::Protocol);
            }
        }
        let old = self.now.index < prior;
        let stale = self.spare.as_ref().is_some_and(|name| name.index < prior);
        let late = !known && index.get() < self.floor;
        let stays = !stale && self.spare.is_some();
        if old && !stays && late {
            return Err(codec::Code::Protocol);
        }
        if !known && !late && !old && stays {
            return Err(codec::Code::Ids);
        }
        self.floor = self.floor.max(prior.get());
        let mut gone = [None; 3];
        if old {
            gone[0] = Some(self.now.index);
        }
        if (old || stale)
            && let Some(name) = self.spare.take()
        {
            if stale {
                gone[1] = Some(name.index);
            } else {
                self.now = name;
            }
        }
        if late {
            gone[2] = Some(index);
        } else if !known {
            let name = Name {
                index,
                id,
                token: Some(token),
            };
            if old && !stays {
                self.now = name;
            } else {
                self.spare = Some(name);
            }
        }
        Ok(gone)
    }

    /// switches to the spare ID, returns the sequence number to retire
    pub(crate) fn fresh(&mut self) -> Option<codec::Varint> {
        let old = mem::replace(&mut self.now, self.spare.take()?).index;
        self.floor = self.floor.max(old.get() + 1);
        Some(old)
    }

    pub(crate) fn tokens(&self) -> impl Iterator<Item = &[u8; 16]> {
        let names = iter::once(&self.now).chain(&self.spare);
        names.filter_map(|name| name.token.as_ref())
    }

    pub(crate) fn is_reset(&self, bytes: &[u8; 16]) -> bool {
        let mut found = false;
        for token in self.tokens() {
            use dope_tls::aws_lc_rs::constant_time::verify_slices_are_equal;
            found |= verify_slices_are_equal(token, bytes).is_ok();
        }
        found
    }
}
