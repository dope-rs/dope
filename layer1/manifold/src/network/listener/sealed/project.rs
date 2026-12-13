use crate::network::listener::{Control, Listener, Spec};
use dope_core::{control, executor};

impl<'watch, 'w, 'd: 'w, P: Spec<'w, 'd>> control::Project<'d> for Listener<'watch, 'w, 'd, P>
where
    Self: executor::raw::App<'d, Access = Self>,
{
    type View<'step>
        = Control<'step, 'watch, 'w, 'd, P>
    where
        Self: 'step,
        'd: 'step;

    fn project<'step>(owner: control::Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Control {
            inner: owner.exclusive(),
        }
    }
}
