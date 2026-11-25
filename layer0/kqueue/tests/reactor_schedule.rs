use std::{num::NonZero, os::fd::AsFd as _, time::Duration};

use dope_kqueue::Kqueue;
use dope_sys::{
    Buffer as _, Errno,
    engine::raw::Register as _,
    io::{
        fd::Fd as _,
        reactor::{
            complete::{self, Event as _},
            read::raw::Entry as _,
            ready::{self, Backend as _, Source as _, store::State as _},
        },
    },
    memory::buffer::Pool as _,
    table::{Files as _, change::Interest as _, registry::State as _},
};
use o3::{depot::map::Plan, mem::quota};

use crate::common::{
    cancel::pending::insert,
    reactor::{Engine, Event, Read, Receive, dispatch},
    reserve_budget,
    slots::inputs::{Layout, Physical},
    socket,
};

pub mod common;

#[test]
fn blocked_receives_preserve_native_lane_progress() {
    for cap in [1, 2, 256] {
        for lane in 0..usize::from(Kqueue::LANES.get()) {
            let (mut backend, _context) = Engine::try_new(
                Receive,
                Layout,
                Plan::fixed::<2>(),
                NonZero::<u32>::MIN.saturating_add(3),
            )
            .expect("native engine");
            let held =
                [(); 2].map(|()| backend.state().view().recv.take().expect("receive buffer"));
            let peers = [Physical::at::<0>(), Physical::at::<1>()].map(|slot| {
                let (socket, mut peer) = socket::try_pair().expect("read socket");
                let parts = backend.state_mut().edit();
                parts.files.install(slot, socket).expect("install read");
                let file = parts.files.try_read(slot).expect("read interest");
                let key = NonZero::<usize>::MIN.saturating_add(u32::from(slot) as usize);
                let echo = insert(parts.reads, Read::recv(file.id(), key))
                    .map_err(|(_, failure)| failure)
                    .expect("read registration");
                file.arm(libc::EV_ADD | libc::EV_ENABLE | libc::EV_DISPATCH, echo);
                peer.write_all(b"r").expect("read readiness");
                peer
            });
            let changes = quota::Ledger::new(2);
            let done = quota::Ledger::new(2);
            // SAFETY: both registered sockets and their pool remain owned by this engine.
            unsafe {
                ready::raw::Poll::wait(
                    &mut backend,
                    Some(Duration::ZERO),
                    &mut reserve_budget(&changes),
                    &mut reserve_budget(&done),
                )
            }
            .expect("blocked native reads");
            let reads = backend.state_mut().edit().reads;
            let resumed = [
                reads.pop_resume().expect("first blocked read"),
                reads.pop_resume().expect("second blocked read"),
            ];
            assert_ne!(resumed[0], resumed[1]);
            for id in resumed {
                reads.queue_resume(id);
            }

            let (control, mut signal) = socket::try_pair().expect("control source");
            // SAFETY: control remains owned until after backend destruction below.
            unsafe {
                backend.register(dope_sys::engine::register::Source {
                    fd: control.as_fd(),
                    interest: dope_sys::engine::register::Interest::Readable,
                })
            }
            .expect("register control");
            for _ in 0..lane {
                backend.cursor();
            }
            let mut delivered = 0;
            for expected in 1..=4 {
                backend
                    .state_mut()
                    .edit()
                    .files
                    .try_read(Physical::at::<1>())
                    .expect("rearm interest")
                    .arm(
                        libc::EV_ENABLE | libc::EV_DISPATCH,
                        NonZero::<usize>::MIN.saturating_add(1),
                    );
                signal.write_all(b"c").expect("control readiness");
                for _ in 0..16 {
                    let ledger = quota::Ledger::<()>::new(cap);
                    let budget = quota::Shared::reserve_all(&ledger);
                    // SAFETY: registered sockets, keys, pool and control source remain live.
                    let state = unsafe {
                        dispatch(&mut backend, &budget, |event| {
                            assert_eq!(event.token(), None);
                            assert_eq!(
                                Kqueue::read::<Errno>(control.as_fd(), &mut [0])
                                    .expect("drain control"),
                                b"c"
                            );
                            delivered += 1;
                        })
                    }
                    .expect("native dispatch")
                    .continue_value()
                    .expect("unexpected native reclamation");
                    // SAFETY: the same turn retains all registered owners and its remaining quota.
                    let _ = unsafe {
                        dope_sys::engine::raw::Poll::commit(&mut backend, budget, || false)
                    }
                    .expect("same-turn commit");
                    assert!(state.is_pending());
                    if delivered == expected && !backend.has_changes() {
                        break;
                    }
                }
                assert_eq!(delivered, expected, "cap {cap}, lane {lane}");
                assert!(
                    !backend.has_changes(),
                    "change progress: cap {cap}, lane {lane}"
                );
            }

            let [first, second] = held;
            drop(first);
            let mut received = 0;
            for _ in 0..16 {
                let ledger = quota::Ledger::<()>::new(cap);
                let budget = quota::Shared::reserve_all(&ledger);
                // SAFETY: the returned buffer and both live reads retain the same engine.
                let result = unsafe {
                    dispatch(&mut backend, &budget, |event| {
                        drop(<Event as complete::Map>::map(event, |buffer| {
                            assert_eq!(buffer.len(), 1);
                            received += 1;
                            drop(buffer);
                        }));
                    })
                }
                .expect("returned receive buffer");
                assert!(result.is_continue(), "unexpected native reclamation");
                // SAFETY: the same turn retains all registered owners and its remaining quota.
                let _ =
                    unsafe { dope_sys::engine::raw::Poll::commit(&mut backend, budget, || false) }
                        .expect("same-turn commit");
                if received == 2 {
                    break;
                }
            }
            assert_eq!(received, 2, "buffer return: cap {cap}, lane {lane}");
            drop(second);
            backend.quiesce().expect("quiesce native reads");
            drop(backend);
            drop(control);
            drop(peers);
        }
    }
}
