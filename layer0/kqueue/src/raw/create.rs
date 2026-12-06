use std::convert::Infallible;

use crate::{Backend, Create, config, engine, permit, reactor, ready};

type Rejected<F> = engine::Rejected<F, Infallible, Infallible>;

impl<C, G, F> engine::raw::Create<C, G, Rejected<F>> for Backend
where
    C: config::Config<G>,
    F: From<Create>,
{
    type Receive = <Self as permit::Source>::Queue<C::Key, C::Index>;

    unsafe fn try_new(
        config: &G,
    ) -> Result<
        (
            Self::Backend,
            <Self::Backend as engine::Buffer>::Context,
            Self::Receive,
        ),
        Rejected<F>,
    > {
        use permit::Empty as _;
        use ready::Backend as _;

        let config = C::config(config);
        let (backend, context) =
            reactor::Engine::try_new(config.receive, config.slots, config.plan, config.capacity)
                .map_err(F::from)
                .map_err(Rejected::Refused)?;
        let receive = Self::Receive::new();
        Ok((backend, context, receive))
    }
}
