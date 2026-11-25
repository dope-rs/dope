use dope_core::driver::{self, retained::flight, route::{self, Identity}, schedule};
use crate::network::{
    connection::{event, pool::{pending, recv::{arrival, delivery, input, reserve}}},
    wire::{self, receive},
};
use crate::app::receive::{Outcome, ingress::{self, Dispatch, Strategy}};
use dope_core::driver::schedule::app::batch::Reserved;
use receive::batch::{self, Items};
use crate::app::receive::{Batch, ingress::Admission};

pub(crate) struct Batched;

type Grant<'turn, 'd, W> = Reserved<'turn, 'd, batch::Capacity<'d, W>>;

impl<'turn, 'd: 'turn, W: wire::Spec + 'd> Admission<'turn, 'd> for Grant<'turn, 'd, W> {
    fn reserve(work: schedule::app::Work<'turn, 'd>, charge_first: bool) -> schedule::Capacity<Self> {
        let Some(slots) = work.remaining().checked_sub(usize::from(charge_first)) else {
            return schedule::Capacity::Exhausted;
        };
        let Some(capacity) = batch::Capacity::fit_spare(batch::Spare::from_usize(slots)) else {
            return schedule::Capacity::Exhausted;
        };
        Reserved::reserve(work, capacity, charge_first)
    }

    fn control(self) {
        self.with((), |(), bound| ((), bound.empty()))
    }
}

const _: () = assert!(
    size_of::<schedule::Capacity<Grant<'static, 'static, wire::Identity>>>()
        == size_of::<Option<Grant<'static, 'static, wire::Identity>>>()
);

impl<W, M> Strategy<W, M> for Batched
where
    W: wire::Spec,
    M: Batch + Dispatch<W, Strategy = Batched>,
    M::Kind: delivery::BorrowedData,
{
    type Value<'input, 'w, 'd> = Items<'input, W>
    where 'd: 'w, 'w: 'input, W: 'w + 'd;
    type Completion = Outcome;
    type Admission<'turn, 'd> = Grant<'turn, 'd, W>
    where 'd: 'turn, W: 'd;

    fn drive_data<'ctx, 'a, 'turn, 'w, 'd: 'w, ID, P, A, K>(
        context: &mut P::Context<'ctx>,
        mut resident: ingress::Resident<'a, 'w, 'd, ID, P>,
        mut recv: ingress::Receive<'a, 'w, 'd, ID, P>,
        data: A,
        work: Self::Admission<'turn, 'd>,
        flights: &flight::Slots<'d, ID>,
        egress: &mut ingress::Egress<'w, 'd, ID, P>,
        runtime: &mut <P::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
        pending: &pending::Queue<'d, ID>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut driver::Context<'_, 'd>,
    )
    where
        ID: Identity + 'd,
        P: ingress::Policy<'w, 'd, ID, Wire = W, Input = M> + 'ctx,
        A: arrival::Arrival<'d, input::Receipt<W, M>, Observed = event::Data<'d, (), K>>,
        K: route::Selection,
        'd: 'turn,
        W: 'w + 'd,
{
        work.with((), |(), bound| {
            let mut backing = None;
            let (input, unused) = match reserve::observe::<ID, P, _, _>(
                context, &mut resident, &mut recv, runtime, data, driver.region_token(),
            ) {
                Ok(data) => {
                    let (input, unused) = data.dispatch(&mut backing, bound);
                    (input.map_err(event::Disposition::Control), unused)
                }
                Err(cause) => (Err(cause), bound.empty()),
            };
            drop(match input {
                Ok(input) => ingress::deliver::<ID, P>(
                    context, resident, recv, input, flights, egress, runtime, pending, turn, driver,
                ),
                Err(cause) => ingress::disposition::<ID, P>(
                    context, resident, recv, cause, flights, egress, runtime, pending, turn, driver,
                ),
            });
            ((), unused)
        });
    }
}
