use std::time;

use crate::{conn, errors, runtime::mux, stream};
use conn::id;
use mux::{auth, handler, protocol};

pub(crate) type Result<T> = std::result::Result<T, errors::Access>;

impl<'a, 'tls, 'd, H, const DOMAIN: u8, B, A> protocol::Io<'a, 'tls, 'd, H, DOMAIN, B, A>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    pub(crate) fn close_at(&mut self, handle: id::Handle<A::Identity, DOMAIN>, now: time::Instant) {
        let _ = self.try_close_at(handle, now);
    }

    pub(crate) fn try_close_at(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        now: time::Instant,
    ) -> Result<()> {
        self.mux
            .as_mut()
            .project()
            .state
            .external(handle, now, |slot| {
                slot?.conn.lifecycle().close(errors::Code::ZERO, Vec::new());
                Ok(())
            })
    }
}
