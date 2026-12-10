use crate::{
    app::receive::{Failure, Outcome},
    network::{
        conn::pool::recv::input,
        listener::{Context, handler},
        wire::{
            self,
            receive::{self, mode, scoped},
        },
    },
};
use dope_core::driver::{self, route::Identity};
use o3::buffer::resident;
use std::pin;

pub(super) fn receive<'call, 'w: 'call, 'd: 'w, ID: Identity + 'd, A>(
    chunk: &'call mut receive::Chunk<'w, 'd, A::Wire, mode::Disabled>,
    auth: &'call resident::Budget<'d>,
    mut app: pin::Pin<&mut A>,
    state: &mut A::Conn,
    scope: &mut Context<'_, 'w, 'd, ID, A>,
    driver: &mut driver::Local<'d>,
) -> Result<Outcome, scoped::Pending<'call>>
where
    A: handler::Application<'w, 'd, ID>,
    A::Input: input::Mode<A::Wire, Kind = input::Scoped>,
{
    scope.progress(driver);
    match scoped::Head::try_new(chunk, auth) {
        Ok(input) => A::receive::<
            <<<A::Wire as wire::Spec>::Receive as receive::Policy<A::Wire>>::Batch<'_>
                as Iterator>::Item,
        >(app.as_mut(), state, scope.reborrow(), input, driver),
        Err(cause) => Ok(Outcome::Failed(Failure::Input(cause))),
    }
}
