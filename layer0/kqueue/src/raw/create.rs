use std::convert::Infallible;

use o3::mem::slot::Occupied;

use crate::{Backend, Create, config, engine, permit, reactor};

type Rejected<'p, F> = engine::Rejected<F, Occupied<'p, Infallible>, Occupied<'p, Infallible>>;

impl<C, G, F> engine::raw::Create<C, G, F> for Backend
where
    C: config::Config<G>,
    F: From<Create>,
{
    type Receive = <Self as permit::Source>::Queue<C::Generation, C::Index>;
    type Cleanup = Infallible;
    type Release = Infallible;

    unsafe fn try_new<'p>(
        config: &G,
        _: &'p mut engine::raw::Recovery<Infallible, Infallible>,
    ) -> Result<
        (
            Self::Backend,
            <Self::Backend as engine::Buffer>::Context,
            Self::Receive,
        ),
        Rejected<'p, F>,
    > {
        use permit::Empty as _;

        let config = C::config(config);
        let (backend, context) = reactor::Engine::try_new(config)
            .map_err(F::from)
            .map_err(Rejected::Refused)?;
        let receive = Self::Receive::new();
        Ok((backend, context, receive))
    }
}
