use crate::network::conn::setup::Native;
use crate::network::conn::slot::transmit::outcome::Progress;
use crate::network::conn::{Source, send_buffered};
use crate::network::wire::{self, terminal};
use dope_core::driver::{
    self,
    retained::flight,
    route::{self, Identity},
};
use dope_core::io::socket;
use std::task;

pub(in crate::network) fn flush<'w, 'd: 'w, const SEAL: bool, ID, W>(
    (native, (send, fields)): &mut crate::Control<'w, 'd, ID, W, impl Native<'d>>,
    slots: &flight::raw::Slots<'d, ID>,
    driver: &mut driver::Local<'d>,
    target: route::Target<'d, ID>,
    source: Source,
) -> Progress
where
    ID: Identity + 'w,
    W: wire::Spec + 'w,
{
    let state = &mut fields.engine.lifecycle;
    if state.close.is_discarded() {
        return Progress::Idle;
    }
    let Some(fd) = native.fd() else {
        return Progress::Idle;
    };
    let end = fields
        .terminal
        .send(&mut fields.engine.recv, socket::raw::Endpoint::receiver(fd));
    let Some(active) = fields.engine.active.vacant() else {
        return Progress::Idle;
    };
    match end {
        terminal::Admission::Open(end) => {
            let result = if SEAL {
                W::close_send::<ID>(&mut fields.wire, send)
            } else {
                W::flush_send::<ID>(&mut fields.wire, send)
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
                        send,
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
                        send,
                        driver,
                    )
                }
            }
        }
        terminal::Admission::Closed if SEAL => Progress::Idle,
        terminal::Admission::Closed => {
            match W::drain_send::<ID>(&mut fields.wire, send, fields.terminal.drain()) {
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
                    send,
                    driver,
                ),
            }
        }
    }
}
