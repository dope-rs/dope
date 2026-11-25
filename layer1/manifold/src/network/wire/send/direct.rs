use dope_core::driver::route::Identity;
use send::{raw::Payload, reclaim};

use crate::network::wire::{self, send, terminal};

/// Direct plaintext egress retaining input through kernel completion.
pub struct Direct;

impl<W: wire::Spec> send::Policy<W> for Direct {
    type Reclaim = reclaim::OnComplete;

    fn prepare<'a, 'd, ID: Identity + 'd, I: send::Source<'a>>(
        context: send::Context<'a, 'd, ID, W, send::Storage<'a, W::SendStorage<'d>>>,
        plain: I,
        end: terminal::Send<'_, terminal::Error<'d, W>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        'd: 'a,
    {
        let send = context.into_state();
        end.output(send.input(plain))
    }
}
