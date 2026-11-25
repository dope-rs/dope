use std::{ops::ControlFlow, task, time};

use dope_sys::{
    engine,
    io::reactor::ready::{self, Backend as _, Source as _, delivery},
};
use o3::mem::quota;

use crate::{
    Kqueue,
    reactor::{Engine, turn::lanes::Resume},
};

impl<'a, C, H: 'a> engine::raw::Dispatch<'a, C, H> for Kqueue
where
    C: ready::Driver<Context: ready::raw::Decode + 'a> + delivery::Context<H, Backend = Engine<C>>,
    C::Error: From<<Engine<C> as ready::Backend<C>>::Failure>,
{
    unsafe fn dispatch<Tag, B>(
        host: &'a mut H,
        quota: &quota::Shared<'_, Tag>,
        mut drain: impl FnMut(&mut H, &quota::Shared<'_, Tag>) -> Result<ControlFlow<B>, C::Failure>,
    ) -> Result<ControlFlow<B, task::Poll<()>>, C::Error> {
        C::backend(host).check()?;
        let cursor = if quota.remaining() == 0 {
            0
        } else {
            C::backend(host).cursor()
        };
        let mut resume = true;
        let mut kernel = true;
        let result = 'turn: loop {
            let mut before = quota.remaining();
            if before == 0 {
                break Ok(());
            }
            let mut step = 0;
            while step < Kqueue::LANES.get() as usize && quota.remaining() != 0 {
                match (cursor + step) % Kqueue::LANES.get() as usize {
                    0 => {
                        if resume {
                            let mut budget = quota.lease_up_to::<(Tag, Resume)>(quota.remaining());
                            resume =
                                unsafe { ready::raw::Poll::resume(C::backend(host), &mut budget) }?
                                    .is_continue();
                            if !resume {
                                // The blocked item consumed one credit without progress.
                                before -= 1;
                            }
                        }
                    }
                    1 => {
                        let remaining = quota.remaining();
                        let done = if step + 1 < Kqueue::LANES.get() as usize {
                            step += 1;
                            remaining
                        } else {
                            0
                        };
                        if kernel || C::backend(host).has_changes() {
                            kernel = unsafe {
                                super::poll(
                                    C::backend(host),
                                    quota,
                                    Some(time::Duration::ZERO),
                                    remaining,
                                    done,
                                )
                            }?;
                        }
                    }
                    2 => {
                        if kernel {
                            kernel = unsafe {
                                super::poll(
                                    C::backend(host),
                                    quota,
                                    Some(time::Duration::ZERO),
                                    0,
                                    quota.remaining(),
                                )
                            }?;
                        }
                    }
                    3 => {
                        let available = quota.remaining();
                        match drain(host, quota) {
                            Ok(ControlFlow::Continue(())) => {
                                resume |= quota.remaining() < available;
                            }
                            Ok(ControlFlow::Break(value)) => {
                                return Ok(ControlFlow::Break(value));
                            }
                            Err(error) => break 'turn Err(error),
                        }
                    }
                    _ => unreachable!("lane"),
                }
                step += 1;
            }
            if quota.remaining() == before {
                break Ok(());
            }
        };
        let more = {
            let backend = C::backend(host);
            backend.has_pending() || backend.can_resume() || backend.has_changes()
        };
        let state = if more {
            task::Poll::Pending
        } else {
            task::Poll::Ready(())
        };
        result
            .map(|()| ControlFlow::Continue(state))
            .map_err(|error| (state, error).into())
    }
}
