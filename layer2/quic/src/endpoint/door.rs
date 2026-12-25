use crate::{
    app, codec, endpoint,
    endpoint::{names, net, shared},
    packet, tls,
};
use dope::timer;
use dope_manifold::{conn, io::layer, log, post};

/// admission of new connections, and what is said to whoever has none
pub(super) struct Door {
    pub(super) tls: tls::Fit<dope_tls::Door>,
    tokens: packet::Tokens,
    pub(super) guests: Vec<u32>,
    missed: layer::Missed,
    /// the tags of those who were turned away last
    away: [u64; Self::HANDS],
    /// up to when the time for refusals is used up, in nanoseconds
    spent: u64,
}

/// who knocks with a first packet
pub(super) struct Guest {
    to: packet::Cid,
    from: packet::Cid,
    /// where he knocked at first, if he comes back with a token
    first: Option<packet::Cid>,
}

/// one datagram to somebody of whom nothing is kept
pub(super) enum Word<'a> {
    Reset([u8; Door::RESET]),
    /// the ID at which he has knocked, and his own
    Versions(&'a [u8], &'a [u8]),
    Retry(Guest),
    /// there is no place for him (RFC 9000, 5.2.2)
    Refused(Guest),
    /// he has lost his place, and reads it with whichever keys he has (10.2.3); his ID, and ours for him
    Ousted(&'a mut tls::Spaces, [packet::Cid; 2]),
}

impl Door {
    /// handshakes at once, and refusals at once: chosen
    const HANDS: usize = 64;
    const RESETS: u32 = 8;
    /// ns for one refusal more, chosen: without a bound a flood leaves a connection 23,000 of 135,000 exchanges
    const GAP: u64 = 100_000;
    const RESET: usize = packet::SMALL - 1;

    pub(super) fn new(tls: tls::Fit<dope_tls::Door>, names: &mut names::Names) -> Self {
        let mut secret = [0; 32];
        for word in secret.as_chunks_mut::<8>().0 {
            *word = names.random().to_be_bytes();
        }
        Self {
            tls,
            tokens: packet::Tokens::new(&secret),
            guests: Vec::new(),
            missed: layer::Missed::new("QUIC"),
            away: [0; Self::HANDS],
            spent: 0,
        }
    }

    /// a guest whose handshake has failed; who goes of his own will has not, and who made room for others hears it
    #[cold]
    pub(super) fn lost<'a, L: log::Log, E>(
        &mut self,
        how: &app::Closed<E>,
        net: &'a mut endpoint::net::Net<'_, impl app::Path>,
        now: timer::Tick,
    ) -> Option<Word<'a>> {
        use dope_tls::Server;
        const NO: u64 = codec::Code::No as u64;
        const APP: u64 = codec::Code::App as u64;
        let from = Some(net.road.path.address());
        let mut word = None;
        let why = match how {
            app::Closed::Broken(crate::Error::Tls(cause, _)) => Some(Server::fault(cause)),
            app::Closed::Broken(crate::Error::Wire(..)) => {
                Some("the peer has broken the rules of QUIC".into())
            }
            app::Closed::Peer { code, .. } => match code.get() {
                NO | APP => return None,
                alert @ 0x100..=0x1ff => {
                    use dope_tls::rustls::{self, AlertDescription};
                    let alert = AlertDescription::from(alert as u8);
                    Some(Server::fault(&rustls::Error::AlertReceived(alert)))
                }
                _ => Some("the peer says that we have broken the rules of QUIC".into()),
            },
            app::Closed::Spare => {
                let ids = [*net.ids.peer.now(), net.ids.own.first().into()];
                let hand = net.crypto.hand.as_mut();
                word = hand.map(|hand| Word::Ousted(&mut hand.spaces, ids));
                Some("it had to make room for others".into())
            }
            _ => None,
        };
        let why = why.map_or(layer::Why::Late, layer::Why::Fault);
        self.missed.add::<L>(from, why, now);
        word
    }

    /// a guest without a place: he is one in the log, however long his hello
    #[cold]
    pub(super) fn away<'a, L: log::Log>(
        &mut self,
        guest: Guest,
        path: &impl app::Path,
        why: layer::Why,
        (names, now): (&names::Names, timer::Tick),
    ) -> Word<'a> {
        use std::mem::replace;
        let tag = names.tag(path, &guest.to);
        if replace(&mut self.away[tag as usize % Self::HANDS], tag) != tag {
            self.missed.add::<L>(Some(path.address()), why, now);
        }
        Word::Refused(guest)
    }

    pub(super) fn welcome<'d, A: app::App<'d>, const N: usize>(
        &mut self,
        guest: &Guest,
        path: A::Path,
        (at, purse, loan): (u32, conn::Ranks<'d>, conn::Loan),
        names: &mut names::Names,
        (now, due): (timer::Tick, timer::Due),
    ) -> Result<endpoint::Link<'d, A, N>, names::Taken> {
        use crate::{
            app::{Hold, params},
            codec::{Ids, Params},
            endpoint::net::Budget,
            stream::Side,
        };
        let id = names.issue(at)?;
        let ids = Ids {
            first: Some(guest.first.unwrap_or(guest.to)),
            own: Some(id.into()),
            retry: guest.first.and(Some(guest.to)),
            reset: Some(names.token(id)),
            ..Params::NONE.ids
        };
        let said = params::<A>(Side::Server, ids, &path);
        let budget = if guest.first.is_some() {
            Budget::Open
        } else {
            Budget::Owed(0)
        };
        let first = names.meet(&path, &guest.to, at).ok();
        let mut net = endpoint::net::Net::new(
            at,
            path,
            budget,
            (id, guest.from),
            (A::MTU, A::DATA[1]),
            now,
        );
        net.crypto.hand = Some(tls::Hand::serve(&self.tls, &guest.to, said, loan));
        let mut link = endpoint::Link::new(Hold::new(Side::Server, 0), net, due, purse);
        link.own.entry.first = first;
        link.own.entry.guest = Some(self.guests.len() as u32);
        self.guests.push(at);
        Ok(link)
    }

    /// whom a packet without a connection lets in, or what its sender hears instead
    pub(super) fn knock<'a>(
        &self,
        head: &packet::Head,
        bytes: &'a [u8],
        (path, now): (&impl app::Path, timer::Tick),
        all: &mut shared::Shared<'_>,
    ) -> Result<Guest, Option<Word<'a>>> {
        use crate::{packet::Level, path::Width};
        let is_wide = bytes.len() >= usize::from(Width::LEAST);
        Err(match head {
            packet::Head::Short { id } if bytes.len() > Self::RESET => {
                Self::reset(*id, all).map(Word::Reset)
            }
            packet::Head::Other { to, from } if is_wide => {
                Some(Word::Versions(&bytes[to.clone()], &bytes[from.clone()]))
            }
            packet::Head::Long {
                level: Level::Initial,
                to,
                from,
                token,
                ..
            } if is_wide && to.as_ref().len() >= 8 => {
                let guest = Guest {
                    to: *to,
                    from: *from,
                    first: self.tokens.read(path, &bytes[token.clone()], now),
                };
                let has_room =
                    || self.guests.len() < Self::HANDS && all.purse.is_free(tls::Hand::COST);
                if guest.first.is_some() || has_room() {
                    return Ok(guest);
                }
                Some(Word::Retry(guest))
            }
            _ => None,
        })
    }

    /// takes the time for one refusal more
    fn spend(&mut self, now: timer::Tick) -> Result<(), net::Block> {
        let now = now.ns();
        let least = now.saturating_sub(Self::HANDS as u64 * Self::GAP);
        let next = self.spent.max(least) + Self::GAP;
        if next > now {
            return Err(net::Block::Enough);
        }
        self.spent = next;
        Ok(())
    }

    /// says it to `place`, no longer than its budget; a refusal only if there is time for it
    pub(super) fn say<'d, P: app::Path>(
        &mut self,
        word: Word<'_>,
        mut place: net::Place<P>,
        now: timer::Tick,
        all: &mut shared::Shared<'_>,
        mail: &mut impl post::Post<'d>,
    ) -> Result<(), net::Stop> {
        use crate::endpoint::net::Sheet;
        use dope_manifold::post::Way;
        match word {
            Word::Reset(_) | Word::Versions(..) | Word::Retry(_) => {}
            Word::Refused(_) | Word::Ousted(..) => self.spend(now)?,
        }
        let mut sheet = Sheet::new(&place.path, &mut place.budget, mail)?;
        let size = self.write(word, (&place.path, now), all, sheet.bytes());
        let count = size.unwrap_or(0);
        let way = Way {
            to: place.path.address(),
            flow: packet::Head::flow(&sheet.bytes()[..count]),
        };
        sheet.send(count, way, mail);
        size?;
        Ok(())
    }

    fn write(
        &self,
        word: Word<'_>,
        (path, now): (&impl app::Path, timer::Tick),
        all: &mut shared::Shared<'_>,
        page: &mut [u8],
    ) -> Result<usize, codec::Code> {
        use crate::codec::Writer;
        let mut out = Writer::new(page);
        match word {
            Word::Reset(reset) => out.put(&reset).or(Err(codec::Code::Internal))?,
            Word::Versions(to, from) => {
                let unused = all.names.random() as u8;
                let list = packet::Head::versions(from, to, unused, &mut out);
                list.or(Err(codec::Code::Internal))?;
            }
            Word::Retry(guest) => {
                let own = packet::Cid::from(all.names.fresh());
                let mut token = [0; 64];
                let mut proof = Writer::new(&mut token);
                self.tokens.write(path, &guest.to, now, &mut proof)?;
                let count = proof.at();
                all.seal
                    .write(&guest.to, &guest.from, &own, &token[..count], &mut out)?;
            }
            Word::Refused(guest) => {
                let size = all.seal.refuse(&guest.to, &guest.from, page);
                return size.ok_or(codec::Code::Internal);
            }
            Word::Ousted(spaces, [to, from]) => {
                return Ok(spaces.close((&to, &from), codec::Code::Refused as u16, page));
            }
        }
        Ok(out.at())
    }

    fn reset(id: packet::Id, all: &mut shared::Shared<'_>) -> Option<[u8; Self::RESET]> {
        let names = &mut all.names;
        if all.resets == Self::RESETS || !names.worker.is_mine(id) {
            return None;
        }
        all.resets += 1;
        let token = names.reset.as_ref()?.token(id);
        let mut packet = [0; Self::RESET];
        for word in packet.chunks_mut(8) {
            word.copy_from_slice(&names.random().to_be_bytes()[..word.len()]);
        }
        packet[0] = 0x40 | packet[0] & 0x3f;
        *packet.last_chunk_mut()? = token;
        Some(packet)
    }
}
