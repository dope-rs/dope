use dope_core::{
    driver::route::Identity,
    io::{recv, transfer},
};
use receive::{discard, mode, reserve};

use crate::network::connection::slot;
use crate::network::wire;
use crate::network::wire::{receive, terminal};

pub(in crate::network::connection) struct Prepared<
    'a,
    'w,
    'd,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    P: mode::Flag,
> where
    'd: 'w,
{
    pub(in crate::network::connection) engine: &'a mut slot::Engine<'d, ID, W>,
    pub(in crate::network::connection) end: terminal::Both<'a, terminal::Error<'w, W>>,
    pub(in crate::network::connection) transaction: <<<W as wire::Spec>::Receive as receive::Policy<
        W,
    >>::Reserve as reserve::Kind<W>>::Transaction<'a, 'w, 'd, ID>,
    pub(in crate::network::connection) credit: P::Binding<'a, 'd, ID>,
    pub(in crate::network::connection) needs_rearm: bool,
}

impl<'a, 'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, P: mode::Flag>
    Prepared<'a, 'w, 'd, ID, W, P>
where
    'd: 'w,
{
    pub(in crate::network::connection) fn capture(
        engine: &mut slot::Engine<'d, ID, W>,
        rearm: &mut bool,
        captured: terminal::Captured,
    ) {
        engine.operations.captured(&engine.establish, captured);
        if let terminal::Captured::Eof | terminal::Captured::Terminal = captured {
            *rearm |= engine.operations.recv.has_cancel();
        }
    }

    pub(in crate::network::connection) fn discard(&mut self, bytes: &mut recv::Lease<'d>) -> (transfer::Len, bool) {
        <<W::Receive as receive::Policy<W>>::Discard as discard::Policy>::consume(
            &mut self.engine.discard,
            bytes,
        )
    }
}
