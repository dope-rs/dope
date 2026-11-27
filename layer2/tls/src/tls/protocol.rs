use dope::core::driver::route;
use std::marker;

use dope::core::{driver::route::table::conn, io::recv};
use dope::net;
use dope::manifold::network::wire;
use dope::manifold::network::wire::{domain, terminal};

use crate::{state, tls};
use crate::tls::{
    endpoint,
    receive::{self, policy},
    roles,
};

pub struct Bootstrap<R: roles::Protocol>(marker::PhantomData<fn() -> R>);

impl<R: roles::Protocol> domain::Allocate<tls::Tls<R>> for Bootstrap<R> {
    fn try_storage<ID: route::Identity>(
        cap: conn::Capacity,
    ) -> Result<endpoint::Sessions<R, ID>, net::Resource> {
        Ok(endpoint::Sessions::from_count(cap.entries()))
    }
}

pub struct Ingress<R: roles::Protocol>(marker::PhantomData<fn() -> R>);

const _: () = {
    use receive::stream;
    use wire::receive::{Policy, batch, eof, mode, reserve};

    impl<R: roles::Protocol> Policy<tls::Tls<R>> for Ingress<R> {
        type Batch<'a>
            = receive::Batch<'a>
        where
            tls::Tls<R>: 'a;
        type Cursor<'w, 'd>
            = stream::Retained<'w, 'd>
        where
            tls::Tls<R>: 'w,
            'd: 'w;
        type Publication = wire::receive::publication::Decoded;
        type Eof = eof::State;
        type Reserve = reserve::Waiting<policy::Policy<R>>;
        type Credit = mode::Enabled;
        /// Plaintext prefixes do not map back to encrypted receive prefixes.
        type Discard = mode::Disabled;

        fn process<'id, 'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
            txn: policy::Transaction<'a, 'w, 'd, R, ID>,
            bytes: &'input mut [u8],
            cap: batch::Grant<'id, 'd, tls::Tls<R>>,
            end: terminal::Both<'_, 'd, terminal::Error<'w, tls::Tls<R>>>,
        ) -> batch::Produced<'id, 'd, Self::Batch<'input>>
        where
            tls::Tls<R>: 'w,
            'd: 'w,
            'w: 'a + 'input,
        {
            let (wire, send, run, recv) = txn.into_parts();
            let (output, result, released) =
                receive::Ingress::new(wire, recv).read_batch(bytes, cap);
            finish(wire, send, run, output, result, released, end)
        }

        fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
            txn: policy::Transaction<'a, 'w, 'd, R, ID>,
            bytes: recv::Lease<'d>,
            end: terminal::Both<'_, 'd, terminal::Error<'w, tls::Tls<R>>>,
        ) -> Option<Self::Cursor<'w, 'd>>
        where
            tls::Tls<R>: 'w,
            'd: 'w,
            'w: 'a,
        {
            let (wire, send, run, recv) = txn.into_parts();
            let (output, result, released) = receive::Ingress::new(wire, recv).retain(bytes);
            finish(wire, send, run, output, result, released, end)
        }
    }

    impl<R: roles::Protocol> eof::Eof<tls::Tls<R>> for Ingress<R> {
        fn eof<'w, 'd: 'w, ID: route::Identity + 'w>(
            wire: &mut tls::Connection<'w, R, ID>,
            end: terminal::Send<'_, 'd, terminal::Error<'w, tls::Tls<R>>>,
        ) where tls::Tls<R>: 'w {
            if let Err(cause) = wire.peer_eof() {
                end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(cause)));
            }
        }
    }

    fn finish<'a, 'w, 'd: 'w, R: roles::Protocol + 'w, ID: route::Identity + 'w, T>(
        wire: &'a mut tls::Connection<'w, R, ID>,
        mut send: Option<tls::Buffered<'a, 'w>>,
        run: &'a mut endpoint::Runtime<'w, 'd, R, ID>,
        output: T,
        result: Result<(), crate::Error>,
        released: bool,
        end: terminal::Both<'_, 'd, terminal::Error<'w, tls::Tls<R>>>,
    ) -> T
    where
        'w: 'a,
    {
        let flushed = match send.as_mut() {
            Some(send) => state::drain(&mut wire.native, send.buffer_mut()),
            None => Ok(()),
        };
        let closed = wire.peer_closed;
        policy::release(send, run, released);
        match result.and(flushed) {
            Ok(()) if closed => end.eof(),
            Ok(()) => {},
            Err(cause) => end.terminal(
                terminal::Terminal::Failed(terminal::Error::from_cause(cause)),
            ),
        }
        output
    }
};
