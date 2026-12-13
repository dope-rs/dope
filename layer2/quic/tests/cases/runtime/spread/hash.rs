use crate::{
    cases::runtime::spread::{
        Binding, Checkpoints, PLAIN, Redirect, SECRET, Setup, Tokens, address, group, initial,
        settled, silent, socket,
    },
    common::{peer, retry::BIND},
};
use dope_quic::runtime::routing;
use o3::mem::raw::Storage;
use std::net::SocketAddr;

type Opaque = Redirect<{ routing::ENTROPY_LEN }>;

fn verify(server: SocketAddr, shards: &mut Checkpoints) {
    let client = socket();
    let scid = [0xb1; 8];
    let mut first = Opaque::ask(server, &client, &[0xc1; 8], &scid);
    let from = address(&client);
    let (prefix, tag) = first.token.split_last_chunk_mut::<16>().expect("Retry tag");
    let tags =
        [0, 1, 2, 3].map(|index| peer::retry_tag(&SECRET, from, prefix, &first.scid, Some(index)));
    let mut owners = tags
        .iter()
        .enumerate()
        .filter(|(_, mac)| mac.as_ref()[..16] == *tag);
    let (home, _) = owners.next().expect("Retry issuer");
    assert!(owners.next().is_none());
    let away = (home + 1) % tags.len();
    let mut odcid = [0xc3; routing::CONNECTION_ID_LEN];
    odcid[0] = away as u8;
    let other = [0xb3; 8];
    let next = Opaque::ask(server, &client, &odcid, &other);
    assert_ne!(first.scid, next.scid);
    tag.copy_from_slice(&tags[away].as_ref()[..16]);
    let foreign = initial(&first.scid, &scid, 1, &first.token).expect("foreign Initial");
    first
        .token
        .last_chunk_mut::<16>()
        .expect("Retry tag")
        .copy_from_slice(&tags[home].as_ref()[..16]);
    client.send_to(&foreign, server).expect("foreign worker");
    silent(&client);
    let mut expected = [0; 4];
    settled(shards, expected);
    for (id, reply) in [(scid, first), (other, next)] {
        reply.accept(server, &client, &id);
        expected[home] += 1;
        settled(shards, expected);
    }
}

#[test]
fn hash_owner() {
    let setup = Setup {
        tokens: Tokens::Retry,
        ..PLAIN
    };
    let count = routing::Count::try_from(4).expect("four shards");
    let workers =
        routing::Group::bind(BIND, count, routing::Spread::new(SECRET)).expect("hash Spread");
    let mut spread = Storage::new(());
    group(
        workers.bindings(spread.clear()).map(Binding::HashSpread),
        PLAIN,
        verify,
    );
    let workers = routing::Group::bind(BIND, count, routing::Direct).expect("hash Direct");
    let mut direct = Storage::new(());
    group(
        workers.bindings(direct.clear()).map(Binding::HashDirect),
        setup,
        verify,
    );
}
