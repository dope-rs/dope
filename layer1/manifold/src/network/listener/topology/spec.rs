use dope_core::driver::route::Identity;

use crate::{
    app::env,
    network::listener::{self, handler, runtime::accept::capture, topology::Bundle},
};

pub trait Spec<'w, 'd: 'w>: Sized + crate::Sealed {
    type Id: Identity + 'd;
    type Env: env::Spec<
            Wire = <Self::App as handler::Application<'w, 'd, Self::Id>>::Wire,
            Native = <Self::App as handler::Application<'w, 'd, Self::Id>>::Native,
        >;
    type App: handler::Application<'w, 'd, Self::Id>;
    type Capture: capture::Capture<Demand = <Self::App as handler::Application<'w, 'd, Self::Id>>::Peer>;
}

impl<'w, 'd: 'w, ID: Identity + 'd, A, E: env::Spec> Spec<'w, 'd> for Bundle<ID, A, E>
where
    E::Wire: 'd,
    A: handler::Application<
            'w,
            'd,
            ID,
            Wire = E::Wire,
            Native = E::Native,
            Peer: handler::For<listener::Socket<E>>,
        >,
{
    type Id = ID;
    type Env = E;
    type App = A;
    type Capture = <A::Peer as handler::For<listener::Socket<E>>>::Capture;
}
