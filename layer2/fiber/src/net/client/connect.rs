use crate::Fiber;
use crate::context;
use crate::manifold::client::attempt::queue::mailbox;
use crate::manifold::client::{attempt, conn};
use crate::net::Io;
use crate::net::client;
use dope::core::driver::route::Identity;
use dope::core::driver::route::KeyTag;
use dope::core::io::socket::option;
use dope::manifold::network::wire::{self, open};
use dope::net::{self, tcp};
use std::mem;
use std::pin::Pin;
use std::task;

type Ticket<'scope, 'w, 'd, T, W, ID> =
    mailbox::Lease<'scope, 'd, T, (), client::Outcome<'d, ID, open::Error<'w, W>>, ID>;

enum Stage<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity> {
    Init(T::Addr),
    Ticket(Option<Ticket<'scope, 'w, 'd, T, W, ID>>),
}

/// A connect operation that owns any waker admission made for its dial ticket.
#[must_use = "a fiber does nothing unless it is driven"]
pub struct Connect<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity = KeyTag<0>> {
    host: client::Handle<'scope, 'w, 'd, T, W, ID>,
    stage: Stage<'scope, 'w, 'd, T, W, ID>,
}

impl<'scope, 'w, 'd, T: net::Transport, W: wire::Spec, ID: Identity>
    Connect<'scope, 'w, 'd, T, W, ID>
{
    pub(super) fn new(host: client::Handle<'scope, 'w, 'd, T, W, ID>, addr: T::Addr) -> Self {
        Self {
            host,
            stage: Stage::Init(addr),
        }
    }
}

impl<T: net::Transport, W: wire::Spec, ID: Identity> Unpin for Connect<'_, '_, '_, T, W, ID> {}

impl<T: net::Transport, W: wire::Spec, ID: Identity> Drop for Connect<'_, '_, '_, T, W, ID> {
    fn drop(&mut self) {
        if let Stage::Ticket(slot) = &mut self.stage
            && let Some(lease) = slot.take()
            && let mailbox::Cancellation::Settled(outcome) = lease.cancel()
        {
            self.host.port.reclaim(outcome);
        }
    }
}

impl<'scope, 'w, 'd, T: net::Transport, W: wire::Spec, ID: Identity> Fiber<'d>
    for Connect<'scope, 'w, 'd, T, W, ID>
{
    type Output = Result<
        Io<'scope, 'w, 'd, W, conn::Id<'d, ID>>,
        client::ConnectError<'d, open::Error<'w, W>, ID>,
    >;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, admit) = call.into_admit();
        let this = this.get_mut();
        if let Stage::Init(addr) = &this.stage {
            let vacant = match this.host.port.pending.try_reserve() {
                Ok(vacant) => vacant,
                Err(error) => {
                    let error = client::ConnectError::Mailbox(error);
                    this.stage = Stage::Ticket(None);
                    return task::Poll::Ready(Err(error));
                }
            };
            let target = attempt::StreamTarget::new(addr, option::Set::EMPTY);
            this.stage = Stage::Ticket(None);
            this.stage = Stage::Ticket(Some(vacant.start((), target)));
        }
        let Stage::Ticket(ticket) = &mut this.stage else {
            return task::Poll::Pending;
        };
        let task::Poll::Ready((outcome, lease)) = admit.poll_slot(Pin::new(ticket)) else {
            return task::Poll::Pending;
        };
        let error = match outcome {
            client::Outcome::Connected(conn) => {
                let io = Io::new(&this.host.port.conns, conn);
                lease.commit();
                return task::Poll::Ready(Ok(io));
            }
            client::Outcome::Activation => client::ConnectError::Activation,
            client::Outcome::Transport(cause) => client::ConnectError::Transport(cause),
            client::Outcome::Open(cause) => client::ConnectError::Open(cause),
        };
        lease.cancel();
        task::Poll::Ready(Err(error))
    }
}

const _: () = assert!(
    mem::size_of::<Connect<'_, '_, '_, tcp::Tcp, wire::Identity>>() == 5 * mem::size_of::<usize>()
);
