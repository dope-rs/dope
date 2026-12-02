use dope_core::driver::route::Identity;
use o3::base::cell::region;

use crate::{
    client::{app, conn},
    network::wire,
};

pub type Receipt<W, R> =
    <<<W as wire::Spec>::Receive as wire::receive::Policy<W>>::Publication as Policy>::Receipt<R>;

pub trait Policy {
    type Receipt<R: Default>: Default;

    fn observe<'w, 'd: 'w, W, ID, A>(
        app: &A,
        id: conn::Id<'d, ID>,
        state: &A::ConnState,
        token: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt<A::Receipt>
    where
        ID: Identity,
        W: wire::Spec + 'd,
        A: app::Application<'w, 'd, W, ID>;

    fn publish<'w, 'd: 'w, W, ID, A>(
        saved: Self::Receipt<A::Receipt>,
        app: &A,
        id: conn::Id<'d, ID>,
        state: &A::ConnState,
        token: &region::Token<region::Identity<'d>>,
    ) -> A::Receipt
    where
        ID: Identity,
        W: wire::Spec + 'd,
        A: app::Application<'w, 'd, W, ID>;
}

pub struct Raw;
pub struct Decoded;

impl Policy for Raw {
    type Receipt<R: Default> = R;

    fn observe<'w, 'd: 'w, W, ID, A>(
        app: &A,
        id: conn::Id<'d, ID>,
        state: &A::ConnState,
        token: &region::Token<region::Identity<'d>>,
    ) -> A::Receipt
    where
        ID: Identity,
        W: wire::Spec + 'd,
        A: app::Application<'w, 'd, W, ID>,
    {
        app.receipt(id, state, token)
    }

    fn publish<'w, 'd: 'w, W, ID, A>(
        saved: A::Receipt,
        _: &A,
        _: conn::Id<'d, ID>,
        _: &A::ConnState,
        _: &region::Token<region::Identity<'d>>,
    ) -> A::Receipt
    where
        ID: Identity,
        W: wire::Spec + 'd,
        A: app::Application<'w, 'd, W, ID>,
    {
        saved
    }
}

impl Policy for Decoded {
    type Receipt<R: Default> = ();

    fn observe<'w, 'd: 'w, W, ID, A>(
        _: &A,
        _: conn::Id<'d, ID>,
        _: &A::ConnState,
        _: &region::Token<region::Identity<'d>>,
    ) where
        ID: Identity,
        W: wire::Spec + 'd,
        A: app::Application<'w, 'd, W, ID>,
    {
    }

    fn publish<'w, 'd: 'w, W, ID, A>(
        (): (),
        app: &A,
        id: conn::Id<'d, ID>,
        state: &A::ConnState,
        token: &region::Token<region::Identity<'d>>,
    ) -> A::Receipt
    where
        ID: Identity,
        W: wire::Spec + 'd,
        A: app::Application<'w, 'd, W, ID>,
    {
        app.receipt(id, state, token)
    }
}
