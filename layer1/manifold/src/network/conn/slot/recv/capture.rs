use crate::network::conn::setup::Native;
use dope_core::driver::route::Identity;
use receive::eof;

use crate::network::conn::slot::types;
use crate::network::wire;
use crate::network::wire::{receive, terminal};

pub trait Capture<W: wire::Spec> {
    fn capture<'w, 'd, ID: Identity + 'w>(
        conn: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    ) where
        W: 'w,
        'd: 'w;
}

impl<W: wire::Spec> Capture<W> for eof::Clean {
    fn capture<'w, 'd, ID: Identity + 'w>(conn: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>)
    where
        W: 'w,
        'd: 'w,
    {
        conn.engine.recv.pause();
    }
}

impl<W> Capture<W> for eof::State
where
    W: wire::Spec,
    W::Receive: eof::Eof<W>,
{
    fn capture<'w, 'd, ID: Identity + 'w>(conn: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>)
    where
        W: 'w,
        'd: 'w,
    {
        if conn.is_recv_done() {
            return;
        }
        let handle = conn.engine.establish.receiver();
        let end = match conn.terminal.send(&mut conn.engine.recv, handle) {
            terminal::Admission::Open(end) => end,
            terminal::Admission::Closed => return,
        };
        <W::Receive as eof::Eof<W>>::eof::<ID>(&mut conn.wire, end);
    }
}
