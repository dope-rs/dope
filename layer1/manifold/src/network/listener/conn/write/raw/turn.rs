use crate::network::{Setup, conn::setup::Native};
use std::mem::MaybeUninit;
use std::{ops::ControlFlow, ptr};

use dope_core::driver::{self, route::Identity, schedule::app};
use dope_net::link::egress::{Charge, data};
use o3::{
    base::{Either, num::bounded},
    buffer::{resident::bound, write},
    mem::{self, lease, slot},
};

use crate::network::{
    conn::egress::{credit, exec, metadata::pool::store::index::Index, reserve},
    listener::{
        self, Queue,
        conn::{
            Ctx, NativeEgress,
            deadline::Kind,
            write::{Deferred, End, HEADER_CAPACITY, error},
        },
        writer::{memory, timers},
    },
    wire,
};

type Capacity = reserve::Capacity<HEADER_CAPACITY>;
type Prefix = reserve::Prefix<HEADER_CAPACITY>;

type Output<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, const LAZY: bool> =
    Turn<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, <M as exec::Mode>::Bound, LAZY>;
type Admission<'out, T> = Result<slot::Occupied<'out, T>, error::Admission>;

#[repr(C)]
pub struct Turn<
    'turn,
    'a,
    'w,
    'd: 'a + 'w + 'turn,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    N: Native<'d> = Setup<'d>,
    G: bound::Bound = <M as exec::Mode>::Bound,
    const LAZY: bool = false,
    Q: reserve::Geometry = Capacity,
    S = MaybeUninit<Charge>,
> {
    pub(super) native: &'a mut NativeEgress<'turn, 'w, 'd, ID, W, B, K, N>,
    pub(super) arena: &'a listener::raw::Arena<'d, ID, B, K, N>,
    pub(super) queue: &'a Queue<'turn, 'd, B, K, M>,
    pub(super) schedule: &'a mut timers::Schedule<'d, ID>,
    pub(super) driver: &'a mut driver::Local<'d>,
    pub(super) work: app::Lease<'turn, 'd>,
    pub(super) reservation: super::Placement<'a, 'd, B, K, N, Q, G>,
    pub(super) charge: S,
}

impl<'w, 'd, ID, W, B, K, M, Q, G, N, S, const LAZY: bool> Drop
    for Turn<'_, '_, 'w, 'd, ID, W, B, K, M, N, G, LAZY, Q, S>
where
    N: Native<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
{
    fn drop(&mut self) {
        // SAFETY: this destructor owns the unpublished prefix.
        drop(unsafe { self.settle::<false, 0>(End::Open, []) });
    }
}

impl<'turn, 'a, 'w, 'd, ID, W, B, K, M, N> Turn<'turn, 'a, 'w, 'd, ID, W, B, K, M, N>
where
    N: Native<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
    pub fn try_admit<'out, const LAZY: bool>(
        context: &'a mut Ctx<'turn, 'w, 'd, ID, W, B, K, M, N>,
        driver: &'a mut driver::Local<'d>,
        turn: &'out mut MaybeUninit<Output<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, LAZY>>,
    ) -> Admission<'out, Output<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, LAZY>>
    where
        for<'mode> Capacity: TryFrom<&'mode listener::Reserve<M>>,
    {
        Turn::prepare(context, driver, turn, MaybeUninit::uninit())
    }
}

impl<'turn, 'a, 'w, 'd, ID, W, B, K, M, N>
    Turn<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, bound::AtMost<0>, false, Prefix, ()>
where
    N: Native<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
    pub fn try_prefix<'out>(
        context: &'a mut Ctx<'turn, 'w, 'd, ID, W, B, K, M, N>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Self>,
    ) -> Admission<'out, Self> {
        Self::prepare(context, driver, output, ())
    }
}

impl<'turn, 'a, 'w, 'd, ID, W, B, K, M, Q, G, N, S, const LAZY: bool>
    Turn<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, G, LAZY, Q, S>
where
    N: Native<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    Q: reserve::Geometry,
    G: bound::Bound,
{
    fn prepare<'out>(
        context: &'a mut Ctx<'turn, 'w, 'd, ID, W, B, K, M, N>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Self>,
        charge: S,
    ) -> Admission<'out, Self>
    where
        for<'mode> Q: TryFrom<&'mode listener::Reserve<M>>,
    {
        let Some(work) = context.work.lease() else {
            context.egress.native.source.io().wake_target().wake();
            return Err(error::Admission::Deferred(Deferred::Turn));
        };
        let schedule = context
            .schedule
            .as_deref_mut()
            .ok_or(error::Admission::Closed)?;

        let place = output.as_mut_ptr();
        // SAFETY: MaybeUninit has the field's layout and accepts its uninitialized storage.
        let grant = unsafe { &mut *(&raw mut (*place).reservation).cast() };
        let egress = &mut context.egress;
        let arena = &*egress.writes;
        super::select::<_, _, _, _, M, _, Q, G, LAZY>(
            &mut egress.native,
            arena,
            egress.queue,
            schedule,
            driver,
            grant,
        )?;
        // SAFETY: selection initialized this turn's phase. Complete it at the same address.
        unsafe {
            (&raw mut (*place).native).write(&mut egress.native);
            (&raw mut (*place).arena).write(arena);
            (&raw mut (*place).queue).write(&egress.queue);
            (&raw mut (*place).schedule).write(schedule);
            (&raw mut (*place).driver).write(driver);
            (&raw mut (*place).work).write(work);
            (&raw mut (*place).charge).write(charge);
            Ok(slot::raw::Vacant::new(output).assume_init())
        }
    }

    /// # Safety
    /// The turn owns its unpublished claim. FLUSH consumes an initialized prefix and its
    /// work lease with destruction disarmed. A nonempty work array owns a rejected body.
    pub(super) unsafe fn settle<const FLUSH: bool, const COUNT: usize>(
        &mut self,
        end: End,
        work: [app::Lease<'_, 'd>; COUNT],
    ) -> Option<app::Lease<'turn, 'd>> {
        // SAFETY: eager admission bound the cell. A lazy turn retains its original phase.
        let (storage, prefix) = match unsafe { self.reservation.entry::<LAZY>() } {
            ControlFlow::Break((storage, written)) => {
                let prefix = if FLUSH {
                    memory::Len::from(unsafe { super::length(*written) }).nonempty()
                } else {
                    None
                };
                (Some(storage), prefix)
            }
            ControlFlow::Continue(_) => (None, None),
        };
        let bound = storage.is_some();
        let (native, schedule, driver) =
            (&mut *self.native, &mut *self.schedule, &mut *self.driver);
        match storage {
            None | Some(super::Storage::Direct) => {
                let body = (COUNT != 0).then(|| unsafe {
                    &raw mut memory::raw::DirectSlot::flight(&mut native.state.send.home).source
                });
                credit::Lane::new(*self.queue).cancel(driver.region_token());
                if !LAZY || bound {
                    if let Some(len) = prefix {
                        // SAFETY: this bound, nonempty prefix retains the original open source.
                        unsafe {
                            memory::raw::DirectSlot::start(
                                native,
                                self.arena,
                                memory::raw::Lengths::prefix(len),
                                driver,
                                schedule,
                                ptr::read(&self.work),
                                end,
                            );
                        }
                        return None;
                    }
                    unsafe { self.arena.release(&mut native.state.send.home) };
                } else if N::RECYCLED {
                    // SAFETY: the clear lane may only retain a forgotten unpublished lease.
                    unsafe { self.arena.detach(&mut native.state.send.home) };
                }
                schedule.cancel(native.source, Kind::Send);
                end.apply(native.source);
                drop(work);
                if let Some(body) = body {
                    // SAFETY: this exclusive arena loan prevents reuse during rejection.
                    unsafe { (*body).assume_init_drop() };
                }
            }
            Some(super::Storage::Queued(queued)) => {
                let (header, slots, pending) = G::into_inner(unsafe { ptr::read(queued) });
                let queue = *self.queue;
                let token = driver.region_token();
                if let Some(len) = prefix {
                    let first = Q::prefix(slots, queue, token);
                    unsafe { super::queue_prefix::<Q, _, _, M>(token, queue, first, header, len) };
                    super::queue_commit(native, unsafe { ptr::read(&self.work) }, end);
                    return None;
                }
                let staged = (COUNT != 0).then(|| &queue.pool.store.node(Q::last(&slots)).cell);
                self.arena.headers.wake(header);
                Q::rollback(slots, queue, token);
                end.apply(native.source);
                super::cancel_idle(native, schedule, pending);
                drop(work);
                if let Some(cell) = staged {
                    let cell = driver.region_token().borrow_mut(cell);
                    // SAFETY: the original writer loan excludes reuse during rejection.
                    unsafe { cell.value.assume_init_drop() };
                }
            }
        }
        FLUSH.then(|| unsafe { ptr::read(&self.work) })
    }

    pub fn finish_wake(output: slot::Occupied<'_, Self>, end: End) {
        let target = output.native.source.io().wake_target();
        drop(Self::finish(output, end));
        target.wake();
    }

    pub fn finish(output: slot::Occupied<'_, Self>, end: End) -> Option<app::Lease<'turn, 'd>> {
        // SAFETY: detaching transfers the initialized turn and its sole work lease.
        unsafe { output.detach().settle::<true, 0>(end, []) }
    }

    pub fn discard(output: slot::Occupied<'_, Self>, end: End) {
        let this = output.detach();
        // SAFETY: the occupied owner transferred the unpublished prefix.
        unsafe {
            drop(this.settle::<false, 0>(end, []));
            ptr::drop_in_place(&raw mut this.work);
        }
    }

    /// # Safety
    /// The staged body belongs to this turn and its destructor is disarmed.
    pub(super) unsafe fn reject_body(&mut self) {
        let work = unsafe { ptr::read(&self.work) };
        drop(unsafe { self.settle::<false, 1>(End::Open, [work]) });
    }

    pub fn written(&self) -> bounded::raw::U32<0, { HEADER_CAPACITY as u32 }> {
        // SAFETY: eager admission bound this output. Lazy turns retain their phase.
        unsafe { self.reservation.written::<LAZY>() }
    }

    pub fn truncate(&mut self, len: usize) {
        // SAFETY: eager admission installed the cell; truncating an empty lazy turn does no work.
        if let ControlFlow::Break((_, written)) = unsafe { self.reservation.entry::<LAZY>() } {
            *written = (*written).min(len);
        }
    }

    pub fn header(&mut self) -> write::raw::Slice<'_, &mut usize> {
        let home = &mut self.native.state.send.home;
        // SAFETY: eager admission bound this cell. A lazy turn establishes its phase here.
        match unsafe { self.reservation.entry::<LAZY>() } {
            ControlFlow::Break((storage, written)) => unsafe { storage.header(home, written) },
            ControlFlow::Continue(vacant) => {
                // SAFETY: only the full grant can leave its claim vacant.
                let (written, frame) = unsafe { super::bind(vacant, home) };
                // SAFETY: binding installed this exclusive, empty prefix.
                unsafe { write::raw::Slice::from_parts(&mut frame.header.bytes, written) }
            }
        }
    }
}

impl<'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N, const LAZY: bool>
    Turn<'turn, 'a, 'w, 'd, ID, W, B, K, M, N, G, LAZY>
where
    N: Native<'d>,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
    G: bound::Bound,
{
    pub fn stage<'out, T: mem::raw::Convert<B>>(
        mut output: slot::Occupied<'out, Self>,
        body: T,
    ) -> slot::Occupied<'out, super::Staged<'turn, 'a, 'w, 'd, ID, W, B, K, M, G, N>> {
        output.get_mut().install_body(body);
        // SAFETY: stage installed the body in this output.
        unsafe { super::Staged::take_body(output) }
    }

    pub fn stage_body<T: mem::raw::Convert<B>>(
        &mut self,
        body: T,
    ) -> mem::Lease<super::Borrowed<'_, Self>, lease::Open> {
        self.install_body(body);
        mem::Lease::open(super::Borrowed(self), ())
    }

    fn install_body<T: mem::raw::Convert<B>>(&mut self, body: T) {
        // SAFETY: eager admission initialized the cell. Lazy admission is resolved once here.
        let frame = match unsafe { self.reservation.entry::<LAZY>() } {
            ControlFlow::Break((storage, _)) => match storage {
                super::Storage::Queued(queued) => {
                    let last = G::get_mut(queued).1.get().1;
                    self.queued_body(last).write((
                        Either::Right(mem::raw::Convert::into(body)),
                        MaybeUninit::uninit(),
                    ));
                    return;
                }
                super::Storage::Direct => {
                    // SAFETY: this claim owns the initialized direct home.
                    unsafe { memory::raw::DirectSlot::flight(&mut self.native.state.send.home) }
                }
            },
            // SAFETY: the selected full grant belongs to this exact vacant claim and row.
            ControlFlow::Continue(vacant) => unsafe {
                super::bind(vacant, &mut self.native.state.send.home).1
            },
        };
        frame
            .source
            .write((mem::raw::Convert::into(body), MaybeUninit::uninit()));
    }

    pub(super) fn queued_body(
        &mut self,
        last: Index<'d>,
    ) -> &mut MaybeUninit<(listener::Payload<B>, MaybeUninit<K>)> {
        let cell = &self.queue.pool.store.node(last).cell;
        &mut self.driver.region_token().borrow_mut(cell).value
    }

    /// # Safety
    /// The staged phase owns an initialized body in this turn.
    pub(super) unsafe fn drop_body(&mut self) {
        match unsafe { self.reservation.ready() } {
            super::Storage::Direct => unsafe {
                memory::raw::DirectSlot::flight(&mut self.native.state.send.home)
                    .source
                    .assume_init_drop();
            },
            super::Storage::Queued(queued) => {
                let last = G::get_mut(queued).1.get().1;
                unsafe { self.queued_body(last).assume_init_drop() };
            }
        }
    }
}
