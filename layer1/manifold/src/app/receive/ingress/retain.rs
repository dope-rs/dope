use dope_core::driver::{self, retained::flight, route::{self, Identity}, schedule};
use crate::network::{
    connection::{event, pool::{pending, recv::{arrival, delivery, input, reserve}}},
    wire::{self, receive},
};
use crate::app::receive::{Outcome, ingress::{self, Dispatch, Strategy}};

pub(crate) struct Retain;

impl<W, M> Strategy<W, M> for Retain
where
    W: input::Execution,
    M: Dispatch<W, Strategy = Retain, Kind = input::Retained>,
    <W::Receive as receive::Policy<W>>::Credit: delivery::Ownership<W>,
{
    type Value<'input, 'w, 'd> = (receive::Chunk<'w, 'd, W>, input::Receipt<W, M>)
    where 'd: 'w, 'w: 'input, W: 'w + 'd;
    type Completion = Outcome;
    type Admission<'turn, 'd> = ingress::Single<'turn, 'd>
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
        let _ = work;
        let input = reserve::observe::<ID, P, _, _>(
            context, &mut resident, &mut recv, runtime, data, driver.region_token(),
        ).and_then(|data| data.retained().map_err(event::Disposition::Control));
        drop(match input {
            Ok(input) => ingress::deliver::<ID, P>(
                context, resident, recv, input, flights, egress, runtime, pending, turn, driver,
            ),
            Err(cause) => ingress::disposition::<ID, P>(
                context, resident, recv, cause, flights, egress, runtime, pending, turn, driver,
            ),
        });
    }
}
