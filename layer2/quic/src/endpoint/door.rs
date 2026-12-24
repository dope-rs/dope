use crate::{
    app, codec, endpoint,
    endpoint::{names, shared},
    packet, tls,
};
use dope::timer;
use dope_manifold::{conn, post};
use dope_tls::aws_lc_rs::error;
use std::ops;

/// admission of new connections
pub(super) struct Door {
    pub(super) tls: tls::Fit<dope_tls::Door>,
    tokens: packet::Tokens,
    pub(super) guests: Vec<u32>,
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

    pub(super) fn new(
        tls: tls::Fit<dope_tls::Door>,
        names: &mut names::Names,
    ) -> Result<Self, error::Unspecified> {
        let mut secret = [0; 32];
        for word in secret.as_chunks_mut::<8>().0 {
            *word = names.random().to_be_bytes();
        }
        Ok(Self {
            tls,
            tokens: packet::Tokens::new(&secret)?,
            guests: Vec::new(),
        })
    }

    pub(super) fn welcome<'d, A: app::App<'d>, const N: usize>(
        &mut self,
        guest: &Guest,
        path: A::Path,
        (at, purse, loan): (u32, conn::Ranks<'d>, conn::Loan),
        names: &mut names::Names,
        now: timer::Tick,
    ) -> Result<endpoint::Link<'d, A, N>, names::Taken> {
        use crate::{
            app::{Hold, params},
            codec::{Ids, Params},
            endpoint::net::{Budget, Net},
            stream::Side,
        };
        use dope_manifold::io::Pace;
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
        let limit = now.after(<A::Pace as Pace>::READ);
        let mut link = endpoint::Link::new(Hold::new(Side::Server, 0), net, limit, purse);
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
