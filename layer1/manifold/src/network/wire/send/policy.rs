use dope_core::driver::route::Identity;
use send::{raw::Payload, reclaim};

use crate::network::wire::{self, send, terminal};

/// Outstanding native output and the storage transition on completion.
pub trait Output<P: reclaim::Policy>: send::Store + Sized {
    fn pending<'a>(
        storage: send::Storage<'a, Self>,
    ) -> send::Prepared<'a, P, impl Payload<'a>>;

    fn completed<'a>(
        done: send::Completion<'a, P, Self>,
    ) -> send::Transition<'a, P, impl Payload<'a>>;
}

impl<S: send::Store> Output<reclaim::OnComplete> for S {
    fn pending<'a>(
        storage: send::Storage<'a, Self>,
    ) -> send::Prepared<'a, reclaim::OnComplete, impl Payload<'a>> {
        storage.empty()
    }

    fn completed<'a>(
        done: send::Completion<'a, reclaim::OnComplete, Self>,
    ) -> send::Transition<'a, reclaim::OnComplete, impl Payload<'a>> {
        send::Transition::completed(done.into_storage())
    }
}

impl<S: send::Consume> Output<reclaim::OnSubmit> for S {
    fn pending<'a>(
        storage: send::Storage<'a, Self>,
    ) -> send::Prepared<'a, reclaim::OnSubmit, impl Payload<'a>> {
        storage.buffered()
    }

    fn completed<'a>(
        done: send::Completion<'a, reclaim::OnSubmit, Self>,
    ) -> send::Transition<'a, reclaim::OnSubmit, impl Payload<'a>> {
        send::Transition::unchanged(done.consume_max().buffered())
    }
}

/// Plaintext transformation and completion policy for one wire layout.
pub trait Policy<W: wire::Spec> {
    type Reclaim: reclaim::Policy;

    /// Whether a connection waiting for shared send storage may retry.
    /// Called only while the pool owns a parked sender.
    fn has_capacity<'w, 'd: 'w, ID: Identity + 'w>(_: &W::Runtime<'w, 'd, ID>) -> bool
    where
        W: 'w,
    {
        true
    }

    fn prepare<'a, 'd, ID: Identity + 'd, I: send::Source<'a>>(
        context: send::Context<'a, 'd, ID, W, send::Storage<'a, W::SendStorage<'d>>>,
        plain: I,
        end: terminal::Send<'_, terminal::Error<'d, W>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        W: 'd,
        'd: 'a;

    fn after_send<'a, 'd, ID: Identity + 'd>(
        context: send::Context<
            'a,
            'd,
            ID,
            W,
            send::Completion<'a, Self::Reclaim, W::SendStorage<'d>>,
        >,
        end: terminal::Send<'_, terminal::Error<'d, W>>,
    ) -> terminal::Processed<send::Transition<'a, Self::Reclaim, impl Payload<'a>>>
    where
        W: 'd,
        'd: 'a,
        W::SendStorage<'d>: Output<Self::Reclaim>,
    {
        end.output(Output::<Self::Reclaim>::completed(context.into_state()))
    }

    /// Completes output after terminal admission has already been consumed.
    fn settle<'a, 'd, ID: Identity + 'd>(
        context: send::Context<
            'a,
            'd,
            ID,
            W,
            send::Completion<'a, Self::Reclaim, W::SendStorage<'d>>,
        >,
        _: Option<terminal::Drain<'_, 'd, W>>,
    ) -> send::Transition<'a, Self::Reclaim, impl Payload<'a>>
    where
        W: 'd,
        'd: 'a,
        W::SendStorage<'d>: Output<Self::Reclaim>,
    {
        Output::<Self::Reclaim>::completed(context.into_state())
    }

    fn flush<'a, 'd, ID: Identity + 'd>(
        context: send::Context<'a, 'd, ID, W, send::Storage<'a, W::SendStorage<'d>>>,
        end: terminal::Send<'_, terminal::Error<'d, W>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        W: 'd,
        'd: 'a,
        W::SendStorage<'d>: Output<Self::Reclaim>,
    {
        end.output(Output::<Self::Reclaim>::pending(context.into_state()))
    }

    /// Drains output after terminal admission has already been consumed.
    fn drain<'a, 'd, ID: Identity + 'd>(
        context: send::Context<'a, 'd, ID, W, send::Storage<'a, W::SendStorage<'d>>>,
        _: Option<terminal::Drain<'_, 'd, W>>,
    ) -> send::Prepared<'a, Self::Reclaim, impl Payload<'a>>
    where
        W: 'd,
        'd: 'a,
        W::SendStorage<'d>: Output<Self::Reclaim>,
    {
        Output::<Self::Reclaim>::pending(context.into_state())
    }

    fn close<'a, 'd, ID: Identity + 'd>(
        context: send::Context<'a, 'd, ID, W, send::Storage<'a, W::SendStorage<'d>>>,
        end: terminal::Send<'_, terminal::Error<'d, W>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        W: 'd,
        'd: 'a,
    {
        let send = context.into_state();
        end.output(send.empty())
    }
}
