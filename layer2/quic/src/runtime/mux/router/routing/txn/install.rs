use std::{pin, time};

use crate::{
    conn, errors,
    proto::{datagram::Size, path::Peer},
    runtime::{brand, mux, routing::registry},
    stream,
};
use conn::{id, scope};
use handler::hook::life::create::{self, Mode as _};
use mux::{auth, handler, router};

pub(in crate::runtime) fn install<'loan, 'storage, 'id, 'd, A, H, const DOMAIN: u8, B>(
    available: registry::Available<'loan, 'storage, 'id, 'd, H::Connection, DOMAIN, B, A::Session>,
    mut handler: pin::Pin<&mut H>,
    binding: &mut router::Binding<'d, A, DOMAIN>,
    scope: brand::Token<'_>,
    mut conn: conn::Connection<'d, DOMAIN, B>,
    tls: Option<A::Session>,
    peer: Peer,
    limit: Size,
    now: time::Instant,
) -> Result<(registry::Key<'id>, id::Handle<A::Identity, DOMAIN>), errors::Connect>
where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
{
    conn.machine_mut()
        .try_open(now, binding.opening_lifetime)
        .map_err(|error| errors::Connect::Protocol(error.into()))?;
    scope::Access::<DOMAIN, B, false>::new(conn.machine_mut(), scope.reborrow())
        .routing()
        .bind_peer(peer);
    let mut entry = available.pop();
    let epoch = entry.metadata_mut().issue();
    let handle = binding.domain.handle(entry.position(), epoch);
    conn.mark(conn::Effects::ROUTING);
    let app = match H::Create::create(create::Event::new((
        handler.as_mut(),
        scope::Access::new(conn.machine_mut(), scope.reborrow()),
        handle,
    ))) {
        create::Decision::Install(app) => app,
        create::Decision::Reject => {
            if entry.metadata().next().is_some() {
                entry.recycle();
            }
            return Err(errors::Connect::ApplicationRejected);
        }
    };
    let key = registry::Key(entry.insert(registry::Slot::new(conn, tls, app, peer, limit)));
    Ok((key, handle))
}
