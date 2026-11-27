//! Fiber adapters for reply attachment and extraction.

pub mod attach;

use std::{mem, task};

use o3::{base::cell::region, depot, mem::rc};

use crate::reply::{
    self, Batch, Lane, Terminal,
    arena::state::{self, Retired},
    order,
    retain::{self, grant::payload},
    slot::End,
    usage::{self, Footprint},
};

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum Acceptance {
    Payload,
    Unit,
    Collected,
    First,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum Accepted {
    Payload,
    Unit,
    Collected,
    First,
    Complete,
}

impl Accepted {
    pub(in crate::reply) const fn acceptance(self) -> Acceptance {
        match self {
            Self::Payload => Acceptance::Payload,
            Self::Unit => Acceptance::Unit,
            Self::Collected | Self::Complete => Acceptance::Collected,
            Self::First => Acceptance::First,
        }
    }

    pub(in crate::reply) const fn observes_data(self) -> bool {
        !matches!(self, Self::Complete)
    }
}

const _: [(); mem::size_of::<Acceptance>()] = [(); mem::size_of::<bool>()];
const _: [(); mem::size_of::<Option<Acceptance>>()] = [(); mem::size_of::<Acceptance>()];
const _: [(); mem::size_of::<Accepted>()] = [(); mem::size_of::<Acceptance>()];
const _: [(); mem::size_of::<Option<Accepted>>()] = [(); mem::size_of::<Option<Acceptance>>()];

pub struct Registration<'s, 'd, D: Footprint, E = D, K = ()> {
    pub(in crate::reply) lane: Lane<'s, 'd, D, E, K>,
    pub(in crate::reply) key: state::EntryKey,
}

impl<'s, 'd, D: Footprint, E, K> Registration<'s, 'd, D, E, K> {
    pub const fn lane(&self) -> Lane<'s, 'd, D, E, K> {
        self.lane
    }

    fn live(&self) -> state::Registered<'s, reply::Arena<'d, D, E, K>, ()> {
        unsafe { depot::raw::Proof::new((self.lane.arena, self.key)) }
    }

    fn slot<'a>(
        &self,
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> (reply::Slot<'a, 's, 'd, D, E>, &'a mut state::Signal<'d>)
    where
        's: 'a,
    {
        reply::Arena::slot(token, self.live())
    }

    pub fn retire_order(self, token: &region::Token<region::Identity<'d>>) -> order::State {
        let order = reply::Arena::registered_order(token, self.live());
        self.retire();
        order
    }

    pub fn retire(self) {
        unsafe { self.lane.defer_retire(Retired::new(self.key.index())) };
    }
}

impl<'s, 'd, D: Footprint, E, K> Registration<'s, 'd, D, E, K> {
    /// # Safety
    /// After Ready, end the sole registration without retiring it again.
    /// Never poll this registration after Ready.
    pub unsafe fn poll_all(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<dope::core::driver::schedule::ready::wake::Waker<'d>>,
    ) -> task::Poll<Result<Batch<'s, 'd, D, E, K>, E>> {
        let (mut slot, signal) = self.slot(token);
        let end = std::ptr::from_mut(&mut slot.state.end);
        match unsafe { &mut *end } {
            End::Complete => {
                let contents = if slot.state.owner.data.is_empty() {
                    unsafe { slot.backing.resources.key(slot.index) }.defer_retire();
                    None
                } else {
                    Some(Terminal {
                        arena: self.lane.arena,
                        index: self.key.index(),
                    })
                };
                task::Poll::Ready(Ok(Batch { contents }))
            }
            End::Failed(failure) => {
                let failure = std::ptr::from_mut(failure);
                let failure = unsafe { End::take_failed::<false>(end, failure) };
                let failure = slot.release_failed(failure);
                unsafe { slot.backing.resources.key(slot.index) }.defer_retire();
                task::Poll::Ready(Err(failure))
            }
            _ => {
                if let Some(wake) = wake {
                    signal.register(wake);
                }
                task::Poll::Pending
            }
        }
    }

    pub fn poll_unit(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<dope::core::driver::schedule::ready::wake::Waker<'d>>,
    ) -> task::Poll<Result<(), E>> {
        let (mut slot, signal) = self.slot(token);
        let end = std::ptr::from_mut(&mut slot.state.end);
        match unsafe { &mut *end } {
            End::Complete => task::Poll::Ready(Ok(())),
            End::Failed(failure) => {
                let failure = std::ptr::from_mut(failure);
                let failure = unsafe { End::take_failed::<false>(end, failure) };
                task::Poll::Ready(Err(slot.release_failed(failure)))
            }
            _ => {
                if let Some(wake) = wake {
                    signal.register(wake);
                }
                task::Poll::Pending
            }
        }
    }
}

impl<'s, 'd, D: Footprint<Amount: usage::ValueAmount>, E, K> Registration<'s, 'd, D, E, K> {
    pub fn poll_first<F: From<E> + From<rc::Error>>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<dope::core::driver::schedule::ready::wake::Waker<'d>>,
    ) -> task::Poll<Result<Option<retain::Node<'s, 'd, D>>, F>> {
        let (mut slot, signal) = self.slot(token);
        let end = std::ptr::from_mut(&mut slot.state.end);
        match unsafe { &mut *end } {
            End::Complete => task::Poll::Ready(slot.try_node().map_err(F::from)),
            End::Failed(failure) => {
                let failure = std::ptr::from_mut(failure);
                let failure = unsafe { End::take_failed::<false>(end, failure) };
                task::Poll::Ready(Err(F::from(slot.release_failed(failure))))
            }
            _ => {
                if let Some(wake) = wake {
                    signal.register(wake);
                }
                task::Poll::Pending
            }
        }
    }

    pub fn poll_stream<F: From<E> + From<rc::Error>>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<dope::core::driver::schedule::ready::wake::Waker<'d>>,
    ) -> task::Poll<Result<Option<retain::Node<'s, 'd, D>>, F>> {
        let (mut slot, signal) = self.slot(token);
        match slot.try_node() {
            Ok(Some(node)) => return task::Poll::Ready(Ok(Some(node))),
            Err(cause) => return task::Poll::Ready(Err(F::from(cause))),
            Ok(None) => {}
        }
        let end = std::ptr::from_mut(&mut slot.state.end);
        match unsafe { &mut *end } {
            End::Complete => task::Poll::Ready(Ok(None)),
            End::Failed(failure) => {
                let failure = std::ptr::from_mut(failure);
                let failure = unsafe { End::take_failed::<false>(end, failure) };
                task::Poll::Ready(Err(F::from(slot.release_failed(failure))))
            }
            _ => {
                if let Some(wake) = wake {
                    signal.register(wake);
                }
                task::Poll::Pending
            }
        }
    }
}

impl<'s, 'd, D: Footprint, E, K> Registration<'s, 'd, D, E, K> {
    pub fn poll_retained<'out, F: From<E> + From<rc::Error>>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<dope::core::driver::schedule::ready::wake::Waker<'d>>,
        place: o3::mem::slot::Vacant<'out, retain::Retained<'s, 'd, D>>,
    ) -> task::Poll<Result<Option<o3::mem::slot::Occupied<'out, retain::Retained<'s, 'd, D>>>, F>>
    {
        let (mut slot, signal) = self.slot(token);
        let end = std::ptr::from_mut(&mut slot.state.end);
        match unsafe { &mut *end } {
            End::Complete => {
                let owner = &mut slot.state.owner;
                let Some((index, front)) = (unsafe { slot.backing.items.fifo_front(&owner.data) })
                else {
                    return task::Poll::Ready(Ok(None));
                };
                let amount = payload::Value::new(front.1.usage());
                let (data, retained) = amount.split();
                let key = unsafe { slot.backing.resources.key(slot.index) };
                let held = match key.try_hold(retained) {
                    Ok(held) => held,
                    Err(cause) => return task::Poll::Ready(Err(F::from(cause))),
                };
                let item = depot::raw::Arena::fifo_detach(unsafe {
                    depot::raw::Proof::new(((&slot.backing.items, &mut owner.data), index))
                });
                let retained = retain::Retained::move_from(place, item, held);
                unsafe { owner.sum.take(amount) };
                key.release_data(data);
                task::Poll::Ready(Ok(Some(retained)))
            }
            End::Failed(failure) => {
                let failure =
                    unsafe { End::take_failed::<false>(end, std::ptr::from_mut(failure)) };
                task::Poll::Ready(Err(F::from(slot.release_failed(failure))))
            }
            _ => {
                if let Some(wake) = wake {
                    signal.register(wake);
                }
                task::Poll::Pending
            }
        }
    }
}

impl<'s, 'd, D: Footprint, K> Registration<'s, 'd, D, D, K> {
    pub fn poll_next(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<dope::core::driver::schedule::ready::wake::Waker<'d>>,
    ) -> task::Poll<Option<D>> {
        let (mut slot, signal) = self.slot(token);
        if let Some(index) = slot.state.owner.data.head() {
            // SAFETY: this exact live head and FIFO belong to the exclusively loaned slot.
            let (value, amount) = depot::raw::Arena::fifo_detach(unsafe {
                depot::raw::Proof::new(((&slot.backing.items, &mut slot.state.owner.data), index))
            })
            .into_inner();
            let key = unsafe { slot.backing.resources.key(slot.index) };
            // SAFETY: this removed item still owns its unchanged amount in this slot's sum.
            unsafe { retain::pool::Payload::new(&mut slot.state.owner.sum, key).remove(amount) }
                .release();
            return task::Poll::Ready(Some(value));
        }
        if let Some(failure) = slot.state.end.take_failure() {
            return task::Poll::Ready(Some(slot.release_failed(failure)));
        }
        if matches!(slot.state.end, End::Complete) {
            task::Poll::Ready(None)
        } else {
            if let Some(wake) = wake {
                signal.register(wake);
            }
            task::Poll::Pending
        }
    }
}
