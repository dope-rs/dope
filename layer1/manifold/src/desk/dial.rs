use crate::{
    conn::{self, life, seat},
    desk::{self, Lend as _, lanes},
    io, worker,
};
use dope::{queue, timer, wake};
use dope_sys::{kernel, ring};
use o3::proof::{outcome, region};
use std::marker;

/// the right to dial the lanes of a desk, for one kind of connection
pub struct Dial<'d, U, I = ()> {
    /// a closing lane whose row is dialled next
    pub(super) leaving: Option<u32>,
    pub(super) brand: marker::PhantomData<(region::Sprout<'d, U>, I)>,
}

impl<'d, U> Dial<'d, U> {
    pub fn at<I>(self) -> Dial<'d, U, I> {
        Dial {
            leaving: self.leaving,
            brand: marker::PhantomData,
        }
    }
}

impl<'d, U: desk::Pool, I, P: desk::Carry<'d, U>> life::Door<'d, P> for Dial<'d, U, I>
where
    P::Host: desk::Lend<'d, U, I>,
{
    type Log = <P::Host as worker::Host>::Log;
    type Pass = ();
    const NEED: u32 = {
        use crate::desk::Desk;
        let () = Desk::<U>::DEPTH;
        1
    };
    const MORE: u32 = 1;
    const DIAL: bool = true;

    fn reserve(host: &mut P::Host, rows: u32) {
        let desk = host.desk();
        desk.lanes.fit::<Self::Log>(rows);
        desk.lanes.crews.reserve(rows as usize);
    }

    fn make(&mut self, host: &mut P::Host) -> P::Hold {
        let desk = host.desk();
        let Some(group) = desk.group(0) else {
            kernel::raw::Native::invalid(format_args!("a desk without a group"))
        };
        desk.lanes.crews.hire(group)
    }

    fn end(
        &mut self,
        (): (),
        hold: &mut P::Hold,
        host: &mut P::Host,
        cause: &io::Cause<P::Error>,
        now: timer::Tick,
    ) {
        use crate::desk::lanes::Loss;
        let loss = match cause {
            io::Cause::Spare => Loss::Given,
            io::Cause::Done | io::Cause::Peer => Loss::Over,
            io::Cause::Protocol(_) => Loss::Denied,
            _ => Loss::Lost,
        };
        host.desk()
            .lose::<Self::Log>(hold.at.number(), P::blame(cause.as_ref()), loss, now);
    }

    fn expire(hold: &P::Hold, host: &mut P::Host, now: timer::Tick) {
        host.desk()
            .refuse::<Self::Log>(hold.at.number(), kernel::Error::ETIMEDOUT, now);
    }

    fn back<F: queue::Field>(
        hold: &P::Hold,
        host: &mut P::Host,
        lane: &queue::Lane<'d, F, queue::Page<'d>>,
        rx: &mut seat::Rx<'d, F>,
    ) {
        if let seat::Rx::Lent(flight, ended) = rx {
            let window = &mut host.desk().lanes.crews.rows[hold.at].window;
            *rx = match (window.rx.take(), flight.take()) {
                (Some(lanes::Rx::Page(page)), None) if *ended => seat::Rx::Ended(lane.show(page).0),
                (Some(lanes::Rx::Page(page)), None) => seat::Rx::Home(lane.show(page).0),
                (Some(lanes::Rx::Front(front)), Some(flight)) => {
                    seat::Rx::Here(lane.reveal(front), flight)
                }
                _ => kernel::raw::Native::invalid(format_args!("window {}", hold.at.number())),
            };
        }
    }

    fn lend<F>(hold: &P::Hold, host: &mut P::Host, rx: &mut seat::Rx<'d, F>) {
        use std::mem::replace;
        let window = &mut host.desk().lanes.crews.rows[hold.at].window;
        if window.shown == 0 {
            return;
        }
        window.rx = Some(match replace(rx, seat::Rx::Lent(None, false)) {
            seat::Rx::Home(page) => lanes::Rx::Page(page.hide()),
            seat::Rx::Ended(page) => {
                *rx = seat::Rx::Lent(None, true);
                lanes::Rx::Page(page.hide())
            }
            seat::Rx::Here(front, flight) => {
                *rx = seat::Rx::Lent(Some(flight), false);
                lanes::Rx::Front(front.hide())
            }
            _ => kernel::raw::Native::invalid(format_args!("missing window {}", hold.at.number())),
        });
    }

    fn land<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat>(
        conns: &mut conn::Conns<'d, K, N>,
        event: worker::Other<'_, 'd>,
        now: timer::Tick,
        host: &mut P::Host,
        bell: &'d wake::Bell,
    ) -> Result<(), outcome::Dry> {
        use crate::conn::Gate;
        let Ok((receipt, slots)) = event.once::<Gate<N>, queue::Connect>() else {
            return Err(outcome::Dry);
        };
        let (peer, result, _) = conns.gates.lane.settle(receipt);
        let (lane, _) = conns.gates.sent[conns.gates.lane.index(&peer) as usize];
        conns.gates.blank.push(peer);
        if matches!(conns.rows[lane as usize].stage, life::Stage::Await) {
            let desk = host.desk();
            match result {
                Ok(()) if desk.lanes.come(lane).is_ok() => {
                    let lanes::Lanes { crews, crowds, .. } = &desk.lanes;
                    let from = crowds.origin(&crews.rows[crews.key(lane)].peer);
                    conns.open(lane, (from, ()), now, host, bell, slots.skip());
                    return Ok(());
                }
                Ok(()) => {}
                Err(cause) => {
                    use dope_sys::socket::Connect;
                    let (Connect::Refused(code) | Connect::Missing(code) | Connect::Failed(code)) =
                        cause;
                    desk.refuse::<Self::Log>(lane, code, now);
                }
            }
            conns.sweep.set(lane as usize, timer::Due::NONE);
        }
        slots.close(conns.stock.files.at(lane));
        conns.release(lane);
        Ok(())
    }

    fn admit<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat, R: ring::raw::Kernel>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        use dope::queue::One;
        if !host.desk().lanes.wants.is_called() {
            return;
        }
        while let Ok(slots) = ring.room()
            && let lanes = &mut host.desk().lanes
            && let Some((lane, _)) = lanes.wants.call().over.pop_front(&mut lanes.crews.rows)
        {
            let lane = lane.number();
            conns.step(lane, life::Event::Spare, now, host, bell, slots);
        }
        while let Ok(slots) = ring.room::<One>()
            && let Some(lane) = host.desk().lanes.wants.as_ref().cut.front()
        {
            let lane = lane.number();
            host.desk()
                .refuse::<Self::Log>(lane, kernel::Error::ECANCELED, now);
            conns.sweep.set(lane as usize, timer::Due::NONE);
            conns.rows[lane as usize].stage = life::Stage::Cut;
            slots.reset(conns.stock.files.at(lane));
        }
        while !ring.is_full::<One>()
            && !conns.gates.blank.is_empty()
            && let lanes = &host.desk().lanes
            && let Some(need) = lanes.crowds.want(&lanes.wants, now)
        {
            use crate::{io::Pace, keep::after};
            use dope::queue::Peer;
            let Some(lane) = conns.reserve(host, 0) else {
                if let Some(at) = conns.door.leaving
                    && matches!(
                        conns.rows[at as usize].stage,
                        life::Stage::Ebb(_) | life::Stage::Lent
                    )
                {
                    break;
                }
                let Some(spare) = host.desk().lanes.spare(now) else {
                    break;
                };
                let Ok(slots) = ring.room() else { break };
                conns.door.leaving = Some(spare);
                conns.step(spare, life::Event::Spare, now, host, bell, slots);
                continue;
            };
            if conns.door.leaving == Some(lane) {
                conns.door.leaving = None;
            }
            let (address, limit) = host.desk().lanes.dial(lane, need, now);
            let slot = conns.stock.files.at(lane);
            if let Err(code) = ring.socket(slot, address.domain(), K::Pace::ALIVE) {
                host.desk().refuse::<Self::Log>(lane, code, now);
                conns.release(lane);
                continue;
            }
            let (Some(mut peer), Ok(slots)) = (conns.gates.blank.pop(), ring.room::<One>()) else {
                kernel::raw::Native::invalid(format_args!("dial admission {lane}"))
            };
            *peer = Peer::from(&address);
            conns.gates.sent[conns.gates.lane.index(&peer) as usize] = (lane, 0);
            let _ = peer.submit::<queue::Connect, _>(slots, slot);
            conns.sweep.set(lane as usize, after(now, limit));
        }
    }

    fn call<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat, R: ring::raw::Kernel>(
        conns: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &mut P::Host,
        ring: &mut queue::Ring<'d, R>,
        bell: &'d wake::Bell,
    ) {
        let lanes = &mut host.desk().lanes;
        if !lanes.wants.is_called() {
            return;
        }
        while let Some(address) = lanes.wants.call().healed.pop() {
            use crate::log::Log;
            let address = address.into_std();
            Self::Log::info(format_args!("{address} answers again"));
        }
        loop {
            let Ok(slots) = ring.room() else {
                host.desk().lanes.crews.recall();
                return;
            };
            let lanes = &mut host.desk().lanes;
            let Some(lane) = lanes.crews.call(&mut lanes.wants) else {
                break;
            };
            conns.step(lane, life::Event::Call, now, host, bell, slots);
        }
        while let Ok(slots) = ring.room()
            && let lanes = &mut host.desk().lanes
            && let Some((lane, stopped)) = lanes.crews.returned(&mut lanes.wants)
        {
            use crate::conn::{
                life::{Ebb, Row, Seats},
                seat::{Seats as _, Wires as _},
            };
            let at = lane as usize;
            if stopped && matches!(conns.rows[at].stage, life::Stage::Open(..)) {
                conns.step(lane, life::Event::Call, now, host, bell, slots);
                continue;
            }
            let Row {
                stage, wire, hold, ..
            } = &mut conns.rows[at];
            let need = Seats::<'d, K, N>::back::<Self>(wire, conns.seats.parts().0, hold, host);
            let slot = conns.stock.files.at(lane);
            match stage {
                life::Stage::Lent => {
                    let _ = Seats::<'d, K, N>::close::<Self>(wire);
                    conns.release(lane);
                }
                life::Stage::Open(..) if need.is_ok() => {
                    let lanes = conns.seats.parts().0;
                    Seats::<'d, K, N>::arm::<false, K, _>(wire, lanes, (lane, slot), 0, slots);
                }
                life::Stage::Ebb(Ebb::Shut(..)) if need.is_ok() => {
                    let lanes = conns.seats.parts().0;
                    Seats::<'d, K, N>::arm::<true, K, _>(wire, lanes, (lane, slot), 0, slots);
                }
                _ => {}
            }
        }
        if conns.tally().line.count != 0 {
            conns.sweep.soon();
        }
    }

    fn rest<K: conn::Kind<'d, Protocol = P, Door = Self>, N: worker::Nat>(
        _: &mut conn::Conns<'d, K, N>,
        now: timer::Tick,
        host: &mut P::Host,
    ) -> timer::Due {
        let lanes = &mut host.desk().lanes;
        if !lanes.wants.is_called() {
            return timer::Due::NONE;
        }
        lanes.wants.settle();
        lanes.crowds.rest(&lanes.wants, now)
    }
}
