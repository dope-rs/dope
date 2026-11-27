use crate::{
    runtime::{
        mux::{auth, router},
        routing::registry,
    },
    stream,
};

pub(in crate::runtime::mux::router) fn sync<'loan, 'storage, 'id, 'd, A, C, const DOMAIN: u8, B>(
    mut routing: registry::Drain<'loan, 'storage, 'id, 'd, C, DOMAIN, B, A::Session>,
    binding: &mut router::Binding<'d, A, DOMAIN>,
) where
    A: auth::Mode<'d, DOMAIN>,
    B: stream::Recv,
{
    let router::Binding { route, issuer, .. } = binding;
    while let Some(issue) = routing.next() {
        let Some(next) = issue.assign(route, issuer) else {
            break;
        };
        routing = next;
    }
}
