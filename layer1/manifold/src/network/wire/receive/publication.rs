use dope_core::driver::route::Identity;
use o3::base::cell::region;

use crate::{
    client::{app, conn},
    network::connection::pool::recv::input,
};

pub trait Policy {
    type Receipt<R: Default>: Default;

    fn observe<'d, ID, A>(
        app: &A,
        id: conn::Id<'d, ID>,
        state: &A::Conn,
        token: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt<<A::Input as input::Mode<A::Wire>>::Receipt>
    where
        ID: Identity,
        A: app::Receive<'d, ID>;

    fn publish<'d, ID, A>(
        saved: Self::Receipt<<A::Input as input::Mode<A::Wire>>::Receipt>,
        app: &A,
        id: conn::Id<'d, ID>,
        state: &A::Conn,
        token: &region::Token<region::Identity<'d>>,
    ) -> <A::Input as input::Mode<A::Wire>>::Receipt
    where
        ID: Identity,
        A: app::Receive<'d, ID>;
}

pub struct Raw;
pub struct Decoded;

impl Policy for Raw {
    type Receipt<R: Default> = R;

    fn observe<'d, ID, A>(
        app: &A,
        id: conn::Id<'d, ID>,
        state: &A::Conn,
        token: &region::Token<region::Identity<'d>>,
    ) -> <A::Input as input::Mode<A::Wire>>::Receipt
    where
        ID: Identity,
        A: app::Receive<'d, ID>,
    {
        app.receipt(id, state, token)
    }

    fn publish<'d, ID, A>(
        saved: <A::Input as input::Mode<A::Wire>>::Receipt,
        _: &A,
        _: conn::Id<'d, ID>,
        _: &A::Conn,
        _: &region::Token<region::Identity<'d>>,
    ) -> <A::Input as input::Mode<A::Wire>>::Receipt
    where
        ID: Identity,
        A: app::Receive<'d, ID>,
    {
        saved
    }
}

impl Policy for Decoded {
    type Receipt<R: Default> = ();

    fn observe<'d, ID, A>(
        _: &A,
        _: conn::Id<'d, ID>,
        _: &A::Conn,
        _: &region::Token<region::Identity<'d>>,
    )
    where
        ID: Identity,
        A: app::Receive<'d, ID>,
    {
    }

    fn publish<'d, ID, A>(
        (): (),
        app: &A,
        id: conn::Id<'d, ID>,
        state: &A::Conn,
        token: &region::Token<region::Identity<'d>>,
    ) -> <A::Input as input::Mode<A::Wire>>::Receipt
    where
        ID: Identity,
        A: app::Receive<'d, ID>,
    {
        app.receipt(id, state, token)
    }
}
