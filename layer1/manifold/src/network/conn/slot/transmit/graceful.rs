use crate::network::conn::setup::Native;
use crate::network::conn::slot::transmit::outcome::Progress;
use crate::network::conn::{Source, send_buffered, slot::types};
use crate::network::wire::{self, terminal};
use dope_core::driver::{
    self,
    retained::flight,
    route::{self, Identity},
};
use dope_core::io::socket;
use std::task;

pub(in crate::network) fn flush<'w, 'd: 'w, const SEAL: bool, ID, W>(
    slot: &mut types::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    source: Source,
) -> Progress
where
    ID: Identity + 'w,
    W: wire::Spec + 'w,
{
    if slot.engine.lifecycle.close.is_discarded() {
        return Progress::Idle;
    }
    let Some(fd) = slot.engine.establish.fd() else {
        return Progress::Idle;
    };
    let end = slot
        .terminal
        .send(&mut slot.engine.recv, socket::raw::Endpoint::receiver(fd));
    let Some(active) = slot.engine.active.vacant() else {
        return Progress::Idle;
    };
    let state = &mut slot.engine.lifecycle;
    match end {
        terminal::Admission::Open(end) => {
            let result = if SEAL {
                W::close_send::<ID>(&mut slot.wire, &mut slot.send)
            } else {
                W::flush_send::<ID>(&mut slot.wire, &mut slot.send)
            };
            match result {
                task::Poll::Pending => {
                    state.wait_send::<W>(true);
                    Progress::Idle
                }
                task::Poll::Ready(Ok(())) => {
                    if SEAL {
                        state.close.seal();
                    }
                    send_buffered::<ID, W, false>(
                        (active, state),
                        fd,
                        slots,
                        target,
                        source,
                        &slot.send,
                        driver,
                    )
                }
                task::Poll::Ready(Err(cause)) => {
                    end.terminal(terminal::Terminal::Failed(cause));
                    if SEAL {
                        state.close.seal();
                    }
                    send_buffered::<ID, W, true>(
                        (active, state),
                        fd,
                        slots,
                        target,
                        source,
                        &slot.send,
                        driver,
                    )
                }
            }
        }
        terminal::Admission::Closed if SEAL => Progress::Idle,
        terminal::Admission::Closed => {
            match W::drain_send::<ID>(&mut slot.wire, &mut slot.send, slot.terminal.drain()) {
                task::Poll::Pending => {
                    state.wait_send::<W>(true);
                    Progress::Idle
                }
                task::Poll::Ready(()) => send_buffered::<ID, W, false>(
                    (active, state),
                    fd,
                    slots,
                    target,
                    source,
                    &slot.send,
                    driver,
                ),
            }
        }
    }
}
