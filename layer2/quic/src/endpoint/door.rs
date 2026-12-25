use crate::{
    app, codec, endpoint,
    endpoint::{names, shared},
    packet, tls,
};
use dope::timer;
use dope_manifold::{conn, io::layer, log, post};
use dope_sys::socket::addr;
use std::ops;

/// admission of new connections
pub(super) struct Door {
    pub(super) tls: tls::Fit<dope_tls::Door>,
    tokens: packet::Tokens,
    pub(super) guests: Vec<u32>,
    missed: layer::Missed,
    /// the tags of those who were turned away last
    away: [u64; Self::HANDS],
}

pub(super) struct Guest {
    to: packet::Cid,
    first: Option<packet::Cid>,
    from: packet::Cid,
}

/// response to a packet without a connection
pub(super) enum Answer {
    Guest(Guest),
    Told,
}

/// a packet sent without a connection
enum Say<'a> {
    Reset([u8; Door::RESET]),
    Versions(&'a ops::Range<usize>, &'a ops::Range<usize>),
    Retry(&'a packet::Cid, &'a packet::Cid),
}

impl Door {
    const HANDS: usize = 64;
    const RESETS: u32 = 8;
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
        }
    }

    /// a guest whose handshake has failed; who goes of its own will has not
    #[cold]
    pub(super) fn lost<L: log::Log, E>(
        &mut self,
        how: &app::Closed<E>,
        from: addr::Internet,
        now: timer::Tick,
    ) {
        use dope_tls::Server;
        const NO: u64 = codec::Code::No as u64;
        const APP: u64 = codec::Code::App as u64;
        let why = match how {
            app::Closed::Broken(crate::Error::Tls(cause, _)) => Server::fault(cause),
            app::Closed::Broken(crate::Error::Wire(..)) => {
                "the peer has broken the rules of QUIC".into()
            }
            app::Closed::Peer { code, .. } => match code.get() {
                NO | APP => return,
                alert @ 0x100..=0x1ff => {
                    use dope_tls::rustls::{self, AlertDescription};
                    let alert = AlertDescription::from(alert as u8);
                    Server::fault(&rustls::Error::AlertReceived(alert))
                }
                _ => "the peer says that we have broken the rules of QUIC".into(),
            },
            _ => return self.missed.add::<L>(Some(from), layer::Why::Late, now),
        };
        self.missed
            .add::<L>(Some(from), layer::Why::Fault(why), now);
    }

    /// a guest for whom there is no place: it hears nothing, knocks again and again, and is one guest
    #[cold]
    pub(super) fn away<L: log::Log>(
        &mut self,
        guest: &Guest,
        path: &impl app::Path,
        why: layer::Why,
        (names, now): (&names::Names, timer::Tick),
    ) {
        use std::mem::replace;
        let tag = names.tag(path, &guest.to);
        if replace(&mut self.away[tag as usize % Self::HANDS], tag) != tag {
            self.missed.add::<L>(Some(path.address()), why, now);
        }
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
            endpoint::net::{Budget, Net},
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
        let mut net = Net::new(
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

    pub(super) fn knock<'d, P: app::Path, I: post::Post<'d>>(
        &mut self,
        head: &packet::Head,
        bytes: &[u8],
        path: &P,
        all: &mut shared::Shared<'d>,
        wire: &mut post::Wire<'d, I>,
    ) -> Option<Answer> {
        use crate::{packet::Level, path::Width};
        use dope_manifold::post::Way;
        let is_wide = bytes.len() >= usize::from(Width::LEAST);
        let (now, mail) = (wire.pass.now, &mut wire.out);
        let say = match head {
            packet::Head::Short { id } if bytes.len() > Self::RESET => {
                Say::Reset(Self::reset(*id, all)?)
            }
            packet::Head::Other { to, from } if is_wide => Say::Versions(to, from),
            packet::Head::Long {
                level: Level::Initial,
                to,
                from,
                token,
                ..
            } if is_wide && to.as_ref().len() >= 8 => {
                let first = self.tokens.read(path, &bytes[token.clone()], now);
                let has_room =
                    || self.guests.len() < Self::HANDS && all.purse.is_free(tls::Hand::COST);
                if first.is_some() || has_room() {
                    return Some(Answer::Guest(Guest {
                        to: *to,
                        first,
                        from: *from,
                    }));
                }
                Say::Retry(to, from)
            }
            _ => return None,
        };
        let right = mail.right().ok()?;
        let Ok(mut page) = mail.blank() else {
            mail.back(right);
            return None;
        };
        let front = path.head();
        let mut out = codec::Writer::new(page.get_mut());
        if out.put(front).is_err() || self.say(say, (bytes, path, now), all, &mut out).is_err() {
            mail.back(right);
            mail.free(page);
            return None;
        }
        let end = out.at();
        page.mark(0..end);
        let way = Way {
            to: path.address(),
            flow: packet::Head::flow(&page.rest()[front.len()..]),
        };
        let held = mail.send(right, page, way);
        mail.drop(held);
        Some(Answer::Told)
    }

    fn say(
        &self,
        say: Say<'_>,
        (bytes, path, now): (&[u8], &impl app::Path, timer::Tick),
        all: &mut shared::Shared<'_>,
        out: &mut codec::Writer<'_>,
    ) -> Result<(), codec::Code> {
        match say {
            Say::Reset(reset) => out.put(&reset).or(Err(codec::Code::Internal)),
            Say::Versions(to, from) => {
                let unused = all.names.random() as u8;
                let (to, from) = (to.clone(), from.clone());
                packet::Head::versions(bytes, to, from, unused, out).or(Err(codec::Code::Internal))
            }
            Say::Retry(to, from) => {
                let own = packet::Cid::from(all.names.fresh());
                let mut token = [0; 64];
                let mut proof = codec::Writer::new(&mut token);
                self.tokens.write(path, to, now, &mut proof)?;
                let count = proof.at();
                all.seal.write(to, from, &own, &token[..count], out)
            }
        }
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
