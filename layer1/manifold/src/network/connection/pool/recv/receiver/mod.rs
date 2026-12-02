use crate::network::connection::duplex::Rearm;
use crate::network::connection::egress::reserve::demand;
use crate::network::connection::pool;
use crate::network::connection::pool::recv::input;
use crate::network::connection::pool::recv::storage::queue::Ops as _;
use crate::network::wire;
use crate::network::wire::receive::reserve::Kind as _;
use dope_core::driver::{receive::credit, route, route::Identity, schedule::ready};
use dope_net::link::egress::data;

pub(crate) mod observed;

pub(crate) mod raw {
    use std::{mem::ManuallyDrop, ptr};

    use dope_core::driver::{
        self,
        result::SubmitError,
        retained::flight,
        route::{Identity, table::Slab},
        schedule,
    };
    use o3::depot::raw::Proof;

    use crate::network::{
        connection::{
            pool::{
                self,
                recv::{self, input, storage::tail},
            },
            slot::types,
        },
        wire::{self, open::Runtime as _},
    };

    pub(crate) fn flush<'a, 'w: 'a, 'd: 'w, ID, W, S: 'a, M, C: 'a>(
        table: &'a mut tail::Table<
            ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
            ID,
            input::Tail<'w, 'd, W, M>,
            recv::State<'d, input::Ingress<W, M>, C>,
        >,
        keys: pool::Keyspace<'d, ID>,
        flights: &flight::Slots<'d, ID>,
        runtime: &mut W::Runtime<'w, 'd, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> Result<
        (),
        (
            tail::Slot<
                'a,
                ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
                ID,
                input::Tail<'w, 'd, W, M>,
            >,
            recv::Borrow<'a, 'd, ID, input::Ingress<W, M>, C>,
            SubmitError,
        ),
    >
    where
        ID: Identity + 'd,
        W: wire::Spec + 'd,
        M: input::Mode<W>,
    {
        let work = turn.reborrow().maint();
        if runtime.is_ready() {
            let Some(lease) = work.lease() else {
                return Ok(());
            };
            if let Some(guard) = runtime.take_ready() {
                guard.retry();
                let () = lease.into_parts().1;
            }
        }
        let passes = table.pending();
        let tail::Table {
            slab,
            tail,
            storage,
        } = table;
        let slab = ptr::from_mut(slab);
        for _ in 0..passes {
            let Some(lease) = work.lease() else { break };
            let Some((head, ())) = storage.rearm.pop() else {
                break;
            };
            let () = lease.into_parts().1;
            let index = *head.key();
            // SAFETY: this exclusive table loan outlives every entry. Rearm
            // contains only initialized paired slots; each successful entry
            // loan ends before the next iteration, and an error returns once.
            let mut head = head.into();
            let mut entry = Slab::occupied(unsafe { Proof::new((&mut *slab, index)) });
            let key = keys.bind_table(entry.key());
            let retry = match entry
                .get_mut()
                .control
                .engine
                .operations
                .recv
                .stop_pending(driver)
            {
                Some(retry) => retry,
                None => match entry.get_mut().submit_recv::<true>(
                    key.target(),
                    flights,
                    driver.context(),
                ) {
                    Ok(retry) => retry,
                    Err(cause) => {
                        drop(head);
                        // SAFETY: this entry still exclusively holds the same
                        // generation and capacity of the paired receive storage.
                        let recv = unsafe { Proof::new((&mut *storage, key)) }.into();
                        return Err((tail::Slot { entry, tail }, recv, cause));
                    }
                },
            };
            if retry.is_needed() {
                head.schedule::<true>(());
            }
        }
        Ok(())
    }
}

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D, O, C>
    pool::Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    pub(crate) fn resume_recv(
        &mut self,
        target: route::Target<'d, ID>,
    ) -> Result<ready::Key<'d>, o3::depot::arena::slab::external::errors::Lookup<route::Epoch, ID>>
    {
        let key = pool::Key::from_target(target);
        let Self {
            slab,
            runtime,
            pending,
            ..
        } = self;
        let (mut entry, mut recv) = slab.try_entry(key)?;
        let slot = &mut **entry.get_mut();
        if !slot.is_recv_done()
            && slot
                .engine
                .operations
                .recv
                .exhaustion()
                .try_resume()
                .is_started()
        {
            recv.rearm.queue();
        }
        if let credit::Take::Ready(wake) = recv.storage.take_credit() {
            let closing = slot.engine.operations.lifecycle.is_closing();
            if !slot.terminal.is_read_done()
                && slot
                    .engine
                    .operations
                    .recv
                    .resume(closing)
                    .is_some_and(Rearm::is_needed)
                && !recv.storage.has_queued()
            {
                recv.rearm.queue();
            }
            if matches!(wake, credit::Wake::Returned) {
                wire::receive::Reserve::<W>::release_recv::<ID>(&mut *runtime);
            }
            if closing {
                pending.bound(key).wake();
            }
        }
        Ok(slot.io().ready_key())
    }
}
