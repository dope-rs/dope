use std::task::Poll;

use dope_core::{driver::route::Identity, io::recv};
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::network::wire::receive::{batch, eof, mode, reserve};
use dope_manifold::network::wire::send::reclaim::OnComplete;

pub struct Deferred<const NEGOTIATE: bool = false> {
    protocol: Poll<bool>,
}

pub type Negotiated = Deferred<true>;

impl<const NEGOTIATE: bool> Deferred<NEGOTIATE> {
    fn receives_payload<B: AsRef<[u8]> + ?Sized>(&mut self, bytes: &B) -> bool {
        let h2 = NEGOTIATE && bytes.as_ref() == b"negotiate";
        self.protocol = Poll::Ready(h2);
        !h2
    }
}

impl<const NEGOTIATE: bool> wire::Spec for Deferred<NEGOTIATE> {
    type Connection<'d, ID: Identity + 'd> = Self;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = ();
    type Runtime<'w, 'd, ID: Identity + 'w>
        = ()
    where
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Self;
    type Receive = Self;
    type Send = Self;

    fn negotiated_protocol<'a, 'w, ID: Identity + 'w>(
        connection: &'a Self::Connection<'w, ID>,
    ) -> Poll<Option<&'a [u8]>> {
        if NEGOTIATE {
            connection.protocol.map(|h2| h2.then_some(b"h2".as_slice()))
        } else {
            Poll::Ready(None)
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w, const NEGOTIATE: bool>
    open::Runtime<'w, 'd, Deferred<NEGOTIATE>, ID> for ()
{
    fn try_open(&mut self) -> Result<Option<(Deferred<NEGOTIATE>, ())>, open::Error<'w, Deferred<NEGOTIATE>>> {
        Ok(Some((Deferred { protocol: Poll::Pending }, ())))
    }
}

impl<const NEGOTIATE: bool> receive::Policy<Deferred<NEGOTIATE>> for Deferred<NEGOTIATE> {
    type Batch<'a> = batch::One<&'a [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Enabled;
    type Publication = receive::publication::Raw;

    fn process<'id, 'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Self>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Self>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>>,
    ) -> batch::Produced<'id, 'd, Self::Batch<'input>>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        let payload = txn.into_wire().receives_payload(bytes);
        {
            drop(end);
            capacity.maybe(payload.then_some(&*bytes))
        }
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Self>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>>,
    ) -> Option<Self::Cursor<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        let output = if txn.into_wire().receives_payload(&bytes) {
            Some(bytes.into_shared())
        } else {
            None
        };
        {
            drop(end);
            output
        }
    }
}

impl<const NEGOTIATE: bool> send::Policy<Deferred<NEGOTIATE>> for Deferred<NEGOTIATE> {
    type Reclaim = OnComplete;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Deferred<NEGOTIATE>>,
        plain: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Deferred<NEGOTIATE>>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Deferred<NEGOTIATE>: 'w,
    {
        if ready.parts().0.protocol.is_ready() {
            ready.submit_input::<_, false>(plain)
        } else {
            ready.empty::<false>()
        }
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Deferred<NEGOTIATE>>,
        _: send::Sent,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Deferred<NEGOTIATE>>>,
    ) -> (send::Progress, send::Availability)
    where
        Deferred<NEGOTIATE>: 'w,
    {
        (ready.idle::<false>(), send::Availability::Unchanged)
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Deferred<NEGOTIATE>>,
        _: send::Sent,
        _: Option<terminal::Drain<'_, 'w, Deferred<NEGOTIATE>>>,
    ) -> (send::Progress, send::Availability)
    where
        Deferred<NEGOTIATE>: 'w,
    {
        let progress = if ready.is_discarded() {
            send::Progress::Discarded
        } else {
            ready.idle::<true>()
        };
        (progress, send::Availability::Unchanged)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Deferred<NEGOTIATE>>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Deferred<NEGOTIATE>>>,
    ) -> send::Progress
    where
        Deferred<NEGOTIATE>: 'w,
    {
        ready.idle::<false>()
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Deferred<NEGOTIATE>>,
        _: Option<terminal::Drain<'_, 'w, Deferred<NEGOTIATE>>>,
    ) -> send::Progress
    where
        Deferred<NEGOTIATE>: 'w,
    {
        ready.idle::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Seal<'a, 'w, 'd, ID, Deferred<NEGOTIATE>>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Deferred<NEGOTIATE>>>,
    ) -> send::Progress
    where
        Deferred<NEGOTIATE>: 'w,
    {
        ready.idle::<false>()
    }
}
