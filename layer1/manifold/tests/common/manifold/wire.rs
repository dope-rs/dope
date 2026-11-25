use std::task::Poll;

use dope_core::{driver::route::Identity, io::recv};
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::network::wire::receive::{batch, eof, mode, reserve};
use dope_manifold::network::wire::send::{Context, Prepared, Storage};
use dope_manifold::network::wire::send::raw::Payload;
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
        end: terminal::Both<'_, terminal::Error<'w, Self>>,
    ) -> terminal::Processed<batch::Produced<'id, Self::Batch<'input>>>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        let payload = txn.into_wire().receives_payload(bytes);
        end.output(capacity.maybe(payload.then_some(&*bytes)))
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Self>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, terminal::Error<'w, Self>>,
    ) -> terminal::Processed<Option<Self::Cursor<'w, 'd>>>
    where
        'd: 'w,
        'w: 'a,
    {
        let output = if txn.into_wire().receives_payload(&bytes) {
            Some(bytes.into_shared())
        } else {
            None
        };
        end.output(output)
    }
}

impl<const NEGOTIATE: bool> send::Policy<Deferred<NEGOTIATE>> for Deferred<NEGOTIATE> {
    type Reclaim = OnComplete;

    fn prepare<'a, 'd, ID: Identity + 'd, I: send::Source<'a>>(
        context: Context<'a, 'd, ID, Self, Storage<'a, ()>>,
        input: I,
        end: terminal::Send<'_, terminal::Error<'d, Self>>,
    ) -> terminal::Processed<Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        'd: 'a,
    {
        let (state, send) = context.into_parts();
        if state.protocol.is_ready() {
            end.output(send.input(input).into_right::<send::Empty>())
        } else {
            end.output(send.empty::<OnComplete>().into_left::<I>())
        }
    }
}
