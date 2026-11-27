mod events;

mod raw {
    #![allow(unsafe_code)]

    use super::events;

    use crate::runtime::mux::handler::hook::{
        data::release,
        set,
        wire::{cert, packet as diagnostic},
    };
    use crate::runtime::routing::LocalRoute as _;
    use crate::{
        conn::{self, wire::ingress},
        errors,
        proto::{epoch, path::Peer},
        runtime::{brand, mux, routing::registry},
        security::relay::Ticket,
        stream,
        wire::packet::{long, version},
    };
    use dope::runtime::civil;
    use dope_sys::io::socket::route::selector;
    use long::sequence::Sequence;
    use mux::{app, auth, handler, output, protocol, router};
    use o3::buffer::{
        bytes::{
            bounded::{self, Value},
            scope::Owner,
        },
        write::Sink as _,
    };
    use router::routing;
    use routing::issuer::Source as _;
    use std::{net, pin, time};

    impl<'a, 'tls, 'd, H, const DOMAIN: u8, B, A> protocol::Io<'a, 'tls, 'd, H, DOMAIN, B, A>
    where
        A: auth::Mode<'d, DOMAIN>,
        H: handler::Handler<'d, DOMAIN, B, A::Identity> + cert::Sink<DOMAIN, A::Identity>,
        B: stream::Recv,
    {
        pub(in crate::runtime) fn recv_input<I, P, S>(
            &mut self,
            from: net::SocketAddr,
            input: I,
            keep: P,
            now: time::Instant,
            epoch: epoch::Sample<S>,
        ) -> Result<(), errors::Receive>
        where
            I: long::Buffer + o3::buffer::raw::Store,
            for<'p> &'p mut I: Sequence,
            P: ingress::Policy<I, B>,
            for<'p> P: ingress::Policy<<&'p mut I as Sequence>::First, B>,
            S: civil::Source,
        {
            let mux = self.mux.as_mut().project();
            let state = mux.state;
            if state.lifecycle.shutting_down {
                return Ok(());
            }
            let outer_bytes = input.as_ref().len();
            let (from, input) = match state.binding.route.prefix() {
                None => (Peer::direct(from), input),
                Some(plan) => Owner::with(input, |owner| {
                    match plan
                        .try_parse(owner.view())
                        .map_err(errors::Receive::Framing)?
                    {
                        selector::Frame::Direct => Ok((Peer::direct(from), owner.into_inner())),
                        selector::Frame::Prefixed { prefix, remaining } => {
                            let ticket =
                                Ticket::try_from(prefix).map_err(errors::Receive::Relay)?;
                            Ok((Peer::relayed(from, ticket), owner.project(remaining)))
                        }
                    }
                })?,
            };
            brand::Token::with(|scope| {
                let router::State {
                    registry,
                    binding,
                    outgoing,
                    receive_workspace: work,
                    server,
                    retry,
                    lifecycle,
                    ..
                } = state;
                let mut sink = mux.handler;
                registry::Scope::with(registry, |mut slots| {
                    if server.is_some()
                        && let Some(req) = version::Unsupported::decode(input.as_ref())
                    {
                        if routing::reset::raw::receive(
                            scope.reborrow(),
                            &mut slots,
                            server.as_ref(),
                            outgoing,
                            binding,
                            from,
                            input.as_ref(),
                            now,
                        )? {
                            return Ok(());
                        }
                        if long::is_initial_size(input.as_ref().len()) {
                            // Two byte-length CIDs and one version fit within this minimum.
                            let len = req.encoded_len();
                            let wire_len = len + from.overhead();
                            let Some(mut slot) = outgoing.reserve(1, wire_len) else {
                                return Ok(());
                            };
                            let mut out = slot.try_buffer(wire_len).map_err(|error| {
                                errors::Receive::Allocation {
                                    error,
                                    requested: wire_len,
                                }
                            })?;
                            if let Some(ticket) = from.ticket()
                                && let Err(error) = out.write_slice(ticket.as_bytes())
                            {
                                slot.recycle(out);
                                return Err(errors::Receive::Allocation {
                                    error,
                                    requested: wire_len,
                                });
                            }
                            let packet = match req.encode(out, 0xc0) {
                                Ok(packet) => packet,
                                Err((packet, error)) => {
                                    slot.recycle(packet);
                                    return Err(errors::Receive::Allocation {
                                        error,
                                        requested: wire_len,
                                    });
                                }
                            };
                            // SAFETY: the original decoded CIDs each include at
                            // most 256 bytes; encoding adds 9 fixed bytes and at
                            // most the same 31-byte ticket prefix, totaling <= 552.
                            let packet =
                                Value::from_raw(unsafe { bounded::raw::Input::new(packet) });
                            slot.commit(output::Flight::plain(from, packet));
                        }
                        return Ok(());
                    }
                    let header = routing::packets::Header::new(input.as_ref());
                    let Some(bytes) = header.dcid::<A::LocalRoute>() else {
                        routing::reset::raw::receive(
                            scope.reborrow(),
                            &mut slots,
                            server.as_ref(),
                            outgoing,
                            binding,
                            from,
                            input.as_ref(),
                            now,
                        )?;
                        return Ok(());
                    };
                    let hash = slots.hash(bytes);
                    let found = slots.find(bytes, hash);
                    if let Some((key, local)) = found {
                        let handle = slots.handle(binding.domain, key);
                        return slots.receive(
                            scope.reborrow(),
                            sink.as_mut(),
                            key,
                            handle,
                            local,
                            binding,
                            work,
                            from,
                            outer_bytes,
                            long::Datagram::protected(input),
                            keep,
                            now,
                        );
                    }
                    if routing::reset::raw::receive(
                        scope.reborrow(),
                        &mut slots,
                        server.as_ref(),
                        outgoing,
                        binding,
                        from,
                        input.as_ref(),
                        now,
                    )? || !routing::packets::Header::new(input.as_ref()).is_initial()
                    {
                        return Ok(());
                    }
                    let Some(server) = server.as_ref() else {
                        return Ok(());
                    };
                    let init = match long::Admission::try_new(input) {
                        Ok(packet) => packet,
                        Err(_) => return Ok(()),
                    };
                    if init.dcid().len() < 8 || lifecycle.admission_closed {
                        return Ok(());
                    }
                    slots.accept(
                        scope.reborrow(),
                        sink.as_mut(),
                        binding,
                        outgoing,
                        work,
                        server,
                        retry.as_ref(),
                        from,
                        outer_bytes,
                        init,
                        keep,
                        epoch,
                        hash,
                        now,
                    )
                })
            })
        }
    }

    impl<'storage, 'id, 'd, C, const DOMAIN: u8, B: stream::Recv, T>
        registry::Scope<'storage, 'id, 'd, C, DOMAIN, B, T>
    {
        pub(in crate::runtime) fn receive<A, H, I, P>(
            &mut self,
            scope: brand::Token<'_>,
            mut sink: pin::Pin<&mut H>,
            key: registry::Key<'id>,
            handle: conn::id::Handle<A::Identity, DOMAIN>,
            local: Option<conn::wire::path::LocalCidKey>,
            binding: &mut router::Binding<'d, A, DOMAIN>,
            work: &mut conn::Workspace,
            from: Peer,
            outer_bytes: usize,
            input: long::Datagram<I>,
            keep: P,
            now: time::Instant,
        ) -> Result<(), errors::Receive>
        where
            A: auth::Mode<'d, DOMAIN, Session = T>,
            H: handler::Handler<'d, DOMAIN, B, A::Identity, Connection = C>
                + cert::Sink<DOMAIN, A::Identity>,
            I: long::Buffer + o3::buffer::raw::Store,
            for<'p> &'p mut I: Sequence,
            P: ingress::Policy<I, B>,
            for<'p> P: ingress::Policy<<&'p mut I as Sequence>::First, B>,
        {
            if let Ok(vn) = version::Negotiation::decode(input.as_ref()) {
                if let Some(token) = conn::wire::path::reset::Token::from_tail(input.as_ref())
                    && routing::reset::raw::detect(self, scope.reborrow(), from, token, now)
                {
                    return Ok(());
                }
                {
                    let mut slot = self.access::<false>(key, scope.reborrow());
                    if slot.conn.routing().is_rejected(&vn) {
                        slot.conn.events().mark(conn::Effects::LIFECYCLE);
                    }
                }
                router::State::<A, C, DOMAIN, B>::reconcile(
                    scope.reborrow(),
                    self,
                    key,
                    binding,
                    now,
                    None,
                );
                return Ok(());
            }
            let wire_len = input.as_ref().len();
            let received = {
                let mut entry = self.entry(key);
                let mut slot = entry.access::<false>(scope.reborrow());
                let token = if slot.conn.routing().is_new(from) {
                    binding
                        .issuer
                        .challenge()
                        .zip(binding.issuer.challenge())
                        .map(|(candidate, previous)| [candidate, previous])
                } else {
                    None
                };
                slot.conn
                    .routing()
                    .begin(from, wire_len, outer_bytes, token);
                let (result, dirty) = {
                    let mut ready = app::Readiness::Preserve;
                    let mut events = events::Events::<_, <<H::Events as set::Dispatch<'d, H, DOMAIN, B, A::Identity>>::Release as release::Mode<'d, H, DOMAIN, B, A::Identity>>::Evidence>::new(|event| match event {
                    events::Event::Diagnostic(detail) => {
                        <<H::Events as set::Dispatch<'d, H, DOMAIN, B, A::Identity>>::Packet as diagnostic::Mode<'d, H, DOMAIN, B, A::Identity>>::diagnostic(sink.as_mut(), from.addr(), detail, wire_len);
                    }
                    events::Event::Certificate(failure) => H::certificate(cert::Event::new((
                        sink.as_mut(), handle, from.addr(), failure,
                    ))),
                    events::Event::Release { proof, source, cause } => {
                        ready.update(<<H::Events as set::Dispatch<'d, H, DOMAIN, B, A::Identity>>::Release as release::Mode<'d, H, DOMAIN, B, A::Identity>>::release(
                            sink.as_mut(), handle, proof, source, cause,
                        ));
                    }
                });
                    let mut access = slot.conn.reborrow::<true>();
                    let mut rx = access.input(work).with_route(local);
                    let received = rx.receive(input, keep, now, &mut events);
                    let ((result, reset), mut dirty) = rx.finish(received).into_parts();
                    if let Some(value) = ready.into_ready() {
                        dirty.set_ready(value);
                    }
                    ((result.map_err(errors::Receive::Packet), reset), dirty)
                };
                slot.conn.events().merge(dirty);
                slot.conn.routing().end_datagram();
                result
            };
            router::State::<A, C, DOMAIN, B>::reconcile(
                scope.reborrow(),
                self,
                key,
                binding,
                now,
                None,
            );
            let (result, reset) = received;
            if reset.is_some_and(|token| routing::reset::raw::detect(self, scope, from, token, now))
            {
                Ok(())
            } else {
                result
            }
        }
    }
}
