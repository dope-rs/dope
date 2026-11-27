use std::{net, time};

use crate::{
    conn::{
        id,
        life::{self, initial, options, tls::clients},
    },
    errors,
    runtime::{
        brand, mux,
        routing::{self, registry},
    },
    stream,
    wire::packet::cid,
};
use mux::{auth, handler, protocol, router};
use protocol::dial::setup;
use router::routing::{issuer::Source as _, txn::install};

impl<'a, 'tls, 'd, H, const DOMAIN: u8, B, A> protocol::Io<'a, 'tls, 'd, H, DOMAIN, B, A>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    pub(crate) fn connect(
        &mut self,
        peer: net::SocketAddr,
        auth: &clients::Authority,
        options: options::Options,
        dcid: Vec<u8>,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect> {
        let dcid = cid::Id::try_from(dcid)?;
        brand::Token::with(|scope| self.connect_in(scope, peer, auth, options, dcid, now))
    }

    pub(crate) fn connect_in<
        'auth,
        Q: setup::Admission<A::Session, Authority = &'auth clients::Authority>,
    >(
        &mut self,
        scope: brand::Token<'_>,
        peer: net::SocketAddr,
        quota: Q,
        options: options::Options,
        dcid: cid::Id,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect> {
        if !routing::PeerRoute::matches(routing::Plain, &dcid) {
            return Err(errors::Connect::InvalidConfig);
        }
        let mux = self.mux.as_mut().project();
        let state = mux.state;
        let mut handler = mux.handler;
        let binding = &mut state.binding;
        registry::Scope::with(&mut state.registry, |mut slots| {
            let (available, limit, local) = slots.reserve(
                binding,
                state.lifecycle.shutting_down,
                state.outgoing.bytes_capacity,
                &options,
            )?;
            let (auth, tls) = quota.reserve()?;
            let auth = auth.try_clone()?;
            let conn = initial::Client::new(dcid, local.value(), options).try_direct::<DOMAIN, B>(
                auth,
                routing::Plain,
                None,
            )?;
            let (key, handle) = install::install(
                available,
                handler.as_mut(),
                binding,
                scope.reborrow(),
                conn,
                tls,
                peer.into(),
                limit,
                now,
            )?;
            slots.publish(key, local, None);
            router::State::<A, H::Connection, DOMAIN, B>::reconcile(
                scope, &mut slots, key, binding, now, None,
            );
            Ok(handle)
        })
    }

    pub(crate) fn connect_with<R: routing::PeerRoute>(
        &mut self,
        peer: net::SocketAddr,
        auth: &clients::Authority,
        options: options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect> {
        brand::Token::with(|scope| self.route_in(scope, peer, auth, options, route, now))
    }

    pub(crate) fn route_in<
        'auth,
        R: routing::PeerRoute,
        Q: setup::Admission<A::Session, Authority = &'auth clients::Authority>,
    >(
        &mut self,
        scope: brand::Token<'_>,
        peer: net::SocketAddr,
        quota: Q,
        options: options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Connect> {
        let mux = self.mux.as_mut().project();
        let state = mux.state;
        let mut handler = mux.handler;
        let binding = &mut state.binding;
        registry::Scope::with(&mut state.registry, |mut slots| {
            let (available, limit, local) = slots.reserve(
                binding,
                state.lifecycle.shutting_down,
                state.outgoing.bytes_capacity,
                &options,
            )?;
            let dcid = binding
                .issuer
                .initial(route)
                .ok_or(errors::Preflight::IdentifierSpaceExhausted)?;
            let (auth, tls) = quota.reserve()?;
            let auth = auth.try_clone()?;
            let conn = initial::Client::new(dcid, local.value(), options)
                .try_direct::<DOMAIN, B>(auth, route, None)?;
            let (key, handle) = install::install(
                available,
                handler.as_mut(),
                binding,
                scope.reborrow(),
                conn,
                tls,
                peer.into(),
                limit,
                now,
            )?;
            slots.publish(key, local, None);
            router::State::<A, H::Connection, DOMAIN, B>::reconcile(
                scope, &mut slots, key, binding, now, None,
            );
            Ok(handle)
        })
    }

    pub(crate) fn reconnect<R: routing::PeerRoute>(
        &mut self,
        options: options::Options,
        again: life::Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Reconnect> {
        brand::Token::with(|scope| self.reconnect_in(scope, (), options, again, route, now))
    }

    pub(crate) fn reconnect_in<R: routing::PeerRoute, Q: setup::Admission<A::Session>>(
        &mut self,
        scope: brand::Token<'_>,
        quota: Q,
        options: options::Options,
        again: life::Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<A::Identity, DOMAIN>, errors::Reconnect> {
        if !quota.matches(again.auth()) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::AuthorityMismatch,
                again,
            ));
        }
        if !again.matches_path(route) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::InvalidConfig,
                again,
            ));
        }
        let mux = self.mux.as_mut().project();
        let state = mux.state;
        let mut handler = mux.handler;
        let binding = &mut state.binding;
        registry::Scope::with(&mut state.registry, |mut slots| {
            let tls = match quota.reserve() {
                Ok((_, tls)) => tls,
                Err(error) => return Err(errors::Reconnect::retained(error, again)),
            };
            let (available, limit, local) = match slots.reserve(
                binding,
                state.lifecycle.shutting_down,
                state.outgoing.bytes_capacity,
                &options,
            ) {
                Ok(reserved) => reserved,
                Err(error) => return Err(errors::Reconnect::retained(error, again)),
            };
            let Some(dcid) = binding.issuer.initial(route) else {
                return Err(errors::Reconnect::retained(
                    errors::Preflight::IdentifierSpaceExhausted,
                    again,
                ));
            };
            let peer = again.peer();
            let (token, auth) = again.into_parts();
            let conn = initial::Client::new(dcid, local.value(), options)
                .try_direct::<DOMAIN, B>(auth, route, Some(token))
                .map_err(errors::Reconnect::consumed)?;
            let (key, handle) = install::install(
                available,
                handler.as_mut(),
                binding,
                scope.reborrow(),
                conn,
                tls,
                peer.into(),
                limit,
                now,
            )
            .map_err(errors::Reconnect::consumed)?;
            slots.publish(key, local, None);
            router::State::<A, H::Connection, DOMAIN, B>::reconcile(
                scope, &mut slots, key, binding, now, None,
            );
            Ok(handle)
        })
    }
}
