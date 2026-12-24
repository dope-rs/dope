use crate::common::{far, wire};
use dope_tls::{
    rustls,
    rustls::{client, crypto, crypto::aws_lc_rs},
};

/// a client that supports only these groups, with a key share for the first
fn knows<const N: usize>(names: [rustls::NamedGroup; N]) -> crypto::CryptoProvider {
    use dope_tls::Client;
    let mut provider = Client::provider();
    let all = aws_lc_rs::ALL_KX_GROUPS.iter();
    let known = names.map(|name| all.clone().find(|group| group.name() == name));
    provider.kx_groups = known.into_iter().flatten().copied().collect();
    provider
}

/// sends its groups without a key share
#[derive(Debug)]
struct Mute;

impl client::KeyShareSelector for Mute {
    fn select_key_shares(
        &self,
        _: Option<usize>,
        _: &[&'static dyn crypto::SupportedKxGroup],
    ) -> client::KeyShareSelection {
        client::KeyShareSelection::new()
    }
}

fn guest(provider: crypto::CryptoProvider, is_mute: bool, more: u8) -> far::Far {
    use crate::{common::tls::roots, hand::shake::with};
    let mut config = roots(provider.into(), true);
    if is_mute {
        config.kx_selector = &Mute;
    }
    let names = (0..more).map(|n| vec![n; 200]);
    config.alpn_protocols.extend(names);
    with(config, 0)
}

struct Meet<const N: usize> {
    groups: [rustls::NamedGroup; N],
    /// the client sends no key share and gets a HelloRetryRequest
    mute: bool,
    /// the hello comes in at least three datagrams, one per turn
    parts: bool,
}

impl<const N: usize> wire::Play for Meet<N> {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::far::{frames, part};
        use dope_tls::rustls::HandshakeKind;
        use std::slice::from_ref;
        let more = if self.parts { 12 } else { 0 };
        let kind = if self.mute {
            HandshakeKind::FullWithHelloRetryRequest
        } else {
            HandshakeKind::Full
        };
        let mut peer = guest(knows(self.groups), self.mute, more);
        let mut count = 0;
        while self.parts && peer.end.kind().1.is_none() {
            let page = peer.end.page(net.now).expect("a part of the hello");
            peer.give(net, &page);
            peer.pass(net);
            count += 1;
        }
        assert_eq!(count >= 3, self.parts, "{count}");
        for _ in 0..4 {
            peer.shake(net);
            peer.pass(net);
        }
        assert_eq!(net.drive.work.host.opened, [0, 1]);
        let page = part(0, 0, b"page", true);
        peer.send(net, from_ref(&page));
        assert!(frames(&peer).any(|frame| frame == page));
        assert_eq!(peer.end.kind(), (Some(kind), Some(self.groups[0])));
        assert!(net.drive.work.host.closed.is_empty());
    }
}

#[test]
fn alone() {
    for group in aws_lc_rs::ALL_KX_GROUPS {
        for (mute, parts) in [(false, false), (false, true), (true, false), (true, true)] {
            let groups = [group.name()];
            wire::door(Meet {
                groups,
                mute,
                parts,
            });
        }
    }
}

/// a key share for one of our groups, next to a group rustls prefers
#[test]
fn named() {
    let own = rustls::NamedGroup::X25519;
    let others = [rustls::NamedGroup::secp256r1, rustls::NamedGroup::secp384r1];
    for [one, other] in [others, [others[1], others[0]]] {
        for parts in [false, true] {
            let groups = [own, one, other];
            let mute = false;
            wire::door(Meet {
                groups,
                mute,
                parts,
            });
        }
    }
}

/// a group no server supports
#[derive(Debug)]
struct Odd;

impl crypto::SupportedKxGroup for Odd {
    fn start(&self) -> Result<Box<dyn crypto::ActiveKeyExchange>, rustls::Error> {
        use dope_tls::rustls::crypto::aws_lc_rs::kx_group::X25519;
        X25519.start()
    }

    fn name(&self) -> rustls::NamedGroup {
        rustls::NamedGroup::X448
    }
}

struct Nobody;
impl wire::Play for Nobody {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        use crate::common::end::Got;
        let mut provider = knows([]);
        provider.kx_groups.push(&Odd);
        let mut peer = guest(provider, false, 0);
        let hello = peer.end.page(net.now).expect("a hello");
        peer.give(net, &hello);
        net.pass();
        let [answer]: [_; 1] = net.sent().try_into().expect("one answer");
        let (got, _) = peer.end.read(&answer.bytes, net.now);
        let (app, code, reason) = (false, 0x128, Vec::new());
        assert_eq!(got, [Got::Close { app, code, reason }]);
        assert_eq!(net.drive.work.host.opened, [0, 0]);
    }
}

#[test]
fn nobody() {
    wire::door(Nobody);
}
