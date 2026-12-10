use crate::network::{
    conn::{Duplex, slot::types},
    listener::conn,
    wire,
};
use dope_core::driver::route::Identity;
use o3::mem::slot;
use std::{
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

type Entry<'w, 'd, ID, W, C, N> = types::Entry<'w, 'd, ID, W, conn::State<'d, ID, C>, N>;

pub(in crate::network::listener::runtime::accept) struct Fields<
    'a,
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    C,
    N,
> {
    row: *mut Entry<'w, 'd, ID, W, C, N>,
    loan: PhantomData<&'a mut ()>,
}

impl<'a, 'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w, C, N> Fields<'a, 'w, 'd, ID, W, C, N> {
    pub(in crate::network::listener::runtime::accept) fn split(
        slot: &'a mut MaybeUninit<ManuallyDrop<Entry<'w, 'd, ID, W, C, N>>>,
    ) -> (slot::raw::Vacant<'a, C>, slot::raw::Vacant<'a, N>, Self) {
        let row = slot.as_mut_ptr().cast::<Entry<'w, 'd, ID, W, C, N>>();
        // SAFETY: ManuallyDrop preserves representation. The two field loans are disjoint and
        // write() exclusively initializes the remaining fields of this same reservation.
        unsafe {
            (
                slot::raw::Vacant::new(&mut *ptr::addr_of_mut!((*row).state.conn).cast()),
                slot::raw::Vacant::new(
                    &mut *ptr::addr_of_mut!((*row).control.engine.establish).cast(),
                ),
                Self {
                    row,
                    loan: PhantomData,
                },
            )
        }
    }

    pub(in crate::network::listener::runtime::accept) fn write(
        self,
        rest: Entry<'w, 'd, ID, W, (), ()>,
    ) {
        let types::Entry {
            control,
            state:
                conn::State {
                    conn: (),
                    admission: admit,
                },
        } = rest;
        let types::Control {
            engine,
            terminal,
            wire,
            send,
            key,
        } = control;
        let Duplex {
            recv,
            lifecycle: life,
            active,
            discard,
            establish: (),
        } = engine;
        let row = self.row;
        // SAFETY: these are exactly the fields retained by split(), disjoint from both loans.
        unsafe {
            ptr::addr_of_mut!((*row).control.engine.recv).write(recv);
            ptr::addr_of_mut!((*row).control.engine.lifecycle).write(life);
            ptr::addr_of_mut!((*row).control.engine.active).write(active);
            ptr::addr_of_mut!((*row).control.engine.discard).write(discard);
            ptr::addr_of_mut!((*row).control.terminal).write(terminal);
            ptr::addr_of_mut!((*row).control.wire).write(wire);
            ptr::addr_of_mut!((*row).control.send).write(send);
            ptr::addr_of_mut!((*row).control.key).write(key);
            ptr::addr_of_mut!((*row).state.admission).write(admit);
        }
    }
}
