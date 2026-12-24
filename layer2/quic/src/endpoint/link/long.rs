use crate::{
    app,
    endpoint::{link, link::fault},
    packet, stream, tls,
};
use dope_manifold::post;
use std::ops;

pub(in crate::endpoint) fn hear<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    hands: &mut link::Hands<'_, 'd, A, I, N>,
    head: &packet::Head,
    bytes: &mut [u8],
) -> Result<link::Verdict, fault::Fault<A::Error>> {
    match head {
        packet::Head::Long {
            level, from, body, ..
        } => long(hands, *level, from, (bytes, body.start)),
        packet::Head::Retry { from, token, .. } => Ok(retry(hands, from, bytes, token)),
        packet::Head::Versions { from, list, .. } => versions(hands, from, &bytes[list.clone()]),
        packet::Head::Short { .. } | packet::Head::Other { .. } => Ok(link::Verdict::Junk),
    }
}

fn long<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    hands: &mut link::Hands<'_, 'd, A, I, N>,
    level: packet::Level,
    from: &packet::Cid,
    came: (&mut [u8], usize),
) -> Result<link::Verdict, fault::Fault<A::Error>> {
    use crate::tls::Got;
    let side = hands.link.own.hold.side;
    let state = &mut hands.link.own.net;
    let Some(hand) = &mut state.crypto.hand else {
        return Ok(link::Verdict::Junk);
    };
    let spaces = &mut hand.spaces;
    if !spaces.is_new() && from != state.ids.peer.now() {
        return Ok(link::Verdict::Junk);
    }
    let now = hands.wire.pass.now;
    let pace = (&mut state.road.pace, now);
    let got = spaces.packet(level, came, pace, hands.all.hands.room())?;
    hands.all.hand(&mut state.crypto);
    match got {
        Got::Junk => return Ok(link::Verdict::Junk),
        Got::Fine => {}
        Got::Close {
            app: top,
            code,
            reason,
        } => {
            let how = app::Closed::Peer {
                app: top,
                code,
                reason,
            };
            return Err(how.into());
        }
    }
    state.heard = now;
    match side {
        stream::Side::Client => state.ids.peer.adopt(*from),
        stream::Side::Server if level == packet::Level::Hand => {
            use crate::endpoint::net::Budget;
            state.road.budget = Budget::Open;
        }
        stream::Side::Server => {}
    }
    if !state.crypto.is_waiting() {
        return Ok(link::Verdict::Heard);
    }
    if side == stream::Side::Server && level == packet::Level::Initial {
        return Ok(link::Verdict::Knock);
    }
    shake(hands, None)?;
    Ok(link::Verdict::Heard)
}

/// `door` is set for a client's first flight
pub(in crate::endpoint) fn shake<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    hands: &mut link::Hands<'_, 'd, A, I, N>,
    door: Option<&tls::Fit<dope_tls::Door>>,
) -> Result<(), fault::Fault<A::Error>> {
    let result = step(hands, door);
    hands.all.hand(&mut hands.link.own.net.crypto);
    result
}

fn step<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    hands: &mut link::Hands<'_, 'd, A, I, N>,
    door: Option<&tls::Fit<dope_tls::Door>>,
) -> Result<(), fault::Fault<A::Error>> {
    use crate::{
        app::Path as _,
        endpoint::{
            Link,
            link::{Open, Own, Stage},
        },
        stream::Dir,
    };
    use dope_manifold::io::Origin;
    let Link { stage, own, table } = &mut *hands.link;
    let Own {
        net: state, hold, ..
    } = own;
    let Some(hand) = &mut state.crypto.hand else {
        return Ok(());
    };
    hand.shake(door)?;
    let Some((peer, keys)) = hand.done(state.ids.peer.now())? else {
        return Ok(());
    };
    state.limits.credit.cap.raise(peer.data);
    table.raise(Dir::Bi, peer.count[0]);
    table.raise(Dir::Uni, peer.count[1]);
    state.road.pace.trip.peer(peer.ack.1, peer.ack.0);
    state.road.peer(peer.mtu);
    state.ids.own.peer(peer.ids.most);
    let names = &mut hands.all.names;
    if let Some(token) = peer.ids.reset {
        state.ids.peer.arm(token);
        names.learn(state.row, &state.ids.peer);
    }
    state.limits.settle::<A::Pace>(peer);
    let from = Origin {
        door: 0,
        peer: Some(state.road.path.address()),
        alpn: hand.alpn(),
        leaf: None,
    };
    *stage = Stage::Open(Open {
        app: A::open(hands.host, hold, from),
        keys,
        since: hands.wire.pass.now,
    });
    if hold.side == stream::Side::Server {
        use crate::codec::Frame;
        state.draft.owe(Frame::Done)?;
        state.crypto.confirm(&mut state.road.pace)?;
        state.crypto.hand = None;
    }
    state.ids.issue(state.row, names, &mut state.draft)?;
    Ok(())
}

fn retry<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    hands: &mut link::Hands<'_, 'd, A, I, N>,
    from: &packet::Cid,
    bytes: &[u8],
    token: &ops::Range<usize>,
) -> link::Verdict {
    let state = &mut hands.link.own.net;
    let Some(hand) = &mut state.crypto.hand else {
        return link::Verdict::Junk;
    };
    let spaces = &mut hand.spaces;
    let first = state.ids.peer.now();
    let is_first = spaces.is_new() && !spaces.has_token();
    if !is_first || first == from || !hands.all.seal.is_right(first, bytes) {
        return link::Verdict::Junk;
    }
    spaces.retry(from, &bytes[token.clone()], &mut state.road.pace);
    state.ids.peer.adopt(*from);
    link::Verdict::Heard
}

fn versions<'d, A: app::App<'d>, I: post::Post<'d>, const N: usize>(
    hands: &mut link::Hands<'_, 'd, A, I, N>,
    from: &packet::Cid,
    list: &[u8],
) -> Result<link::Verdict, fault::Fault<A::Error>> {
    use crate::codec::Code;
    let state = &hands.link.own.net;
    let hand = state.crypto.hand.as_ref();
    let is_new = hand.is_some_and(|hand| hand.spaces.is_new());
    let is_ours = list.as_chunks().0.contains(&1u32.to_be_bytes());
    if is_ours || !is_new || from != state.ids.peer.now() {
        return Ok(link::Verdict::Junk);
    }
    let how = app::Closed::Peer {
        app: false,
        code: (Code::Version as u16).into(),
        reason: Vec::new(),
    };
    Err(how.into())
}
