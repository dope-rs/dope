use core::{cell, mem::MaybeUninit, pin, task::Poll};

use o3::{
    depot::array::{self, bits},
    mem::slot,
};

use crate::{
    driver::schedule::{
        app,
        ready::task::{self, topology},
    },
    executor::task::{
        self as abi,
        context::{self, wake},
        storage::slots::{Bindings, Index},
    },
};

use super::{DomainTag, Drive, Error, Group};

#[derive(Clone, Copy)]
#[repr(C, align(8))]
struct State<const N: usize> {
    current: bits::Set<Index<N>, N>,
    next: bits::Set<Index<N>, N>,
    live: bits::Set<Index<N>, N>,
}

pub(super) struct Ready<'d, const N: usize> {
    members: cell::Cell<State<N>>,
    endpoint: topology::Endpoint<'d, Index<N>>,
}

#[repr(transparent)]
pub(super) struct Vacancy<const N: usize>(Index<N>);

impl<const N: usize> Vacancy<N> {
    pub(super) const fn index(&self) -> Index<N> {
        self.0
    }
}

pub struct Drain<'group, 'out, 'call, 'turn, 'd: 'turn, F, const N: usize> {
    slots: pin::Pin<&'group mut [MaybeUninit<F>; N]>,
    bindings: pin::Pin<&'group Bindings<'d, N>>,
    ready: pin::Pin<&'group Ready<'d, N>>,
    domain: &'group mut task::Domain<'d, DomainTag, N>,
    endpoint: Option<topology::Drain<'group, 'd, Index<N>>>,
    context: &'call mut context::Context<'turn, 'd>,
    output: slot::Occupied<'out, Drive<N>>,
    initial: bool,
}

impl<'group, 'out, 'call, 'turn, 'd: 'turn, F, const N: usize>
    Drain<'group, 'out, 'call, 'turn, 'd, F, N>
{
    pub(super) fn new(
        group: pin::Pin<&'group mut Group<'d, F, N>>,
        context: &'call mut context::Context<'turn, 'd>,
        output: slot::raw::Vacant<'out, Drive<N>>,
        initial: bool,
    ) -> Self {
        let this = group.project();
        let ready = this.ready.into_ref();
        let mut state = ready.members.get();
        if state.current.is_empty() {
            let next = state.next.intersect(state.live);
            if !next.is_empty() {
                state.current = next;
                state.next = state.next.without(state.live);
                ready.members.set(state);
            }
        }
        Self {
            slots: this.slots,
            bindings: this.bindings.into_ref(),
            ready,
            domain: this.domain,
            endpoint: ready.get_ref().endpoint.drain(),
            context,
            output: output.insert(Drive {
                completed: bits::Set::EMPTY,
                error: None,
            }),
            initial,
        }
    }

    pub fn finish(
        self,
    ) -> (
        slot::Occupied<'out, Drive<N>>,
        &'call mut context::Context<'turn, 'd>,
    ) {
        let Self {
            endpoint,
            context,
            output,
            ..
        } = self;
        drop(endpoint);
        (output, context)
    }
}

impl<'turn, 'd: 'turn, F: abi::Fiber<'d>, const N: usize> Iterator
    for Drain<'_, '_, '_, 'turn, 'd, F, N>
{
    type Item = F::Output;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let mut state = self.ready.members.get();
            let index = if self.initial {
                let index = if let Some(index) = state.current.first() {
                    state.current.remove(index);
                    self.ready.members.set(state);
                    index
                } else {
                    let Some(endpoint) = self.endpoint.as_mut() else {
                        break;
                    };
                    let Some(index) = endpoint.pop() else {
                        break;
                    };
                    index
                };
                self.initial = false;
                index
            } else if let Some(index) = state.current.first() {
                let Some(_permit) = self.context.work().permit() else {
                    self.context.requeue();
                    return None;
                };
                state.current.remove(index);
                self.ready.members.set(state);
                index
            } else {
                let Some(endpoint) = self.endpoint.as_mut() else {
                    break;
                };
                match endpoint.next(self.context.work()) {
                    app::Next::Item(index, _permit) => index,
                    app::Next::Empty => break,
                    app::Next::Exhausted(_) => {
                        self.context.requeue();
                        return None;
                    }
                }
            };
            let attach = self.ready.attach(index);
            let mut slot = index.project(self.slots.as_mut());
            let node = self.bindings.at(index);
            let bound = match task::raw::Binding::get(node) {
                Some(bound) => bound,
                None => {
                    let admit = match self.domain.try_admit() {
                        Ok(admit) => admit,
                        Err(error) => {
                            let mut state = self.ready.members.get();
                            state.next.insert(index);
                            self.ready.members.set(state);
                            self.output.get_mut().error.get_or_insert(Error(error));
                            return None;
                        }
                    };
                    // SAFETY: this vacant pinned node and edge belong to this domain.
                    unsafe { task::raw::Binding::bind_leased(node, admit, attach) }
                }
            };
            let wake = wake::Waker::from_parent(bound.waker());
            let poll = {
                // SAFETY: selection retains this initialized fiber in its final pinned slot.
                let fiber = unsafe {
                    slot.as_mut()
                        .map_unchecked_mut(|slot| slot.assume_init_mut())
                };
                let mut child = self.context.child(wake);
                F::poll(context::PollCall {
                    fiber,
                    context: &mut child,
                })
            };
            let Poll::Ready(output) = poll else {
                continue;
            };
            // SAFETY: this node was admitted by this group's exact domain.
            let claim = unsafe { bound.reclaim(self.domain) };
            let mut state = self.ready.members.get();
            match claim {
                task::Reclaim::Reusable => state.next.remove(index),
                task::Reclaim::Retired => state.next.insert(index),
            }
            state.live.remove(index);
            self.ready.members.set(state);
            // SAFETY: reclaim detached this exact live slot before its sole drop.
            unsafe { slot.get_unchecked_mut().assume_init_drop() };
            self.output.get_mut().completed.insert(index);
            return Some(output);
        }
        if self.ready.is_ready() {
            self.context.requeue();
        }
        None
    }
}

impl<'d, const N: usize> Ready<'d, N> {
    pub(super) fn try_new(
        parent: task::Parent<'d>,
        live: bits::Set<Index<N>, N>,
    ) -> Result<Self, task::Error> {
        Ok(Self {
            members: cell::Cell::new(State {
                current: bits::Set::EMPTY,
                next: live,
                live,
            }),
            endpoint: topology::Endpoint::try_new(parent)?,
        })
    }

    pub(super) fn vacant(&self) -> Option<Vacancy<N>> {
        let state = self.members.get();
        let index = state.live.union(state.next).complement().first()?;
        Some(Vacancy(index))
    }

    pub(super) fn fill(self: pin::Pin<&Self>, slot: Vacancy<N>) {
        let mut state = self.members.get();
        state.live.insert(slot.0);
        state.next.insert(slot.0);
        self.members.set(state);
    }

    pub(super) fn attach<'a>(
        self: pin::Pin<&'a Self>,
        index: Index<N>,
    ) -> topology::Edge<'a, 'd, Index<N>> {
        self.get_ref().endpoint.attach(index)
    }

    pub(super) fn is_ready(&self) -> bool {
        let state = self.members.get();
        let ready = state.current.union(state.next).intersect(state.live);
        !ready.is_empty() || !self.endpoint.is_empty()
    }

    pub(super) fn len(&self) -> array::Len<N> {
        self.live().len()
    }

    pub(super) fn live(&self) -> bits::Set<Index<N>, N> {
        self.members.get().live
    }
}

const _: () = {
    assert!(core::mem::size_of::<State<16>>() == core::mem::size_of::<u64>());
    assert!(core::mem::align_of::<State<16>>() == core::mem::align_of::<u64>());
    assert!(core::mem::size_of::<cell::Cell<State<16>>>() == core::mem::size_of::<u64>());
    assert!(core::mem::size_of::<Ready<'static, 16>>() == 3 * core::mem::size_of::<usize>());
};
