use crate::network::wire;
use crate::network::wire::{failure, open};
use dope_core::{
    driver,
    driver::route::{Identity, KeyTag},
};

use crate::client::attempt;

/// Final typed sink for one wire-open failure.
pub trait Sink<
    'w,
    'd,
    W: wire::Spec<OpenFailure = M> + 'w,
    ID: Identity = KeyTag<0>,
    M = <W as wire::Spec>::OpenFailure,
    R = (),
>
{
    fn fail(
        &self,
        attempt: attempt::Completion<'_, 'd, ID, R>,
        cause: open::Error<'w, W>,
        driver: &mut driver::Local<'d>,
    );
}

impl<'w, 'd, W, P: ?Sized, ID: Identity, R> Sink<'w, 'd, W, ID, failure::Never, R> for P
where
    W: wire::Spec<OpenFailure = failure::Never> + 'w,
{
    fn fail(
        &self,
        _: attempt::Completion<'_, 'd, ID, R>,
        cause: open::Error<'w, W>,
        _: &mut driver::Local<'d>,
    ) {
        cause.eliminate()
    }
}
