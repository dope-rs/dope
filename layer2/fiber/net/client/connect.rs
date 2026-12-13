use crate::manifold::client::attempt::queue::mailbox;
use crate::manifold::client::{attempt, conn};
use crate::net::Io;
use crate::net::client;
use crate::task::{Fiber, context};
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

#[pin_project::pin_project]
enum Stage<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity> {
    Init(T::Addr),
    Ticket(#[pin] Option<Ticket<'scope, 'w, 'd, T, W, ID>>),
}

/// A connect operation that owns any waker admission made for its dial ticket.
#[must_use = "a fiber does nothing unless it is driven"]
pub struct Connect<'scope, 'w, 'd: 'w, T: net::Transport, W: wire::Spec, ID: Identity = KeyTag<0>> {
    host: &'scope client::Port<'w, 'd, T, W, ID>,
    stage: Stage<'scope, 'w, 'd, T, W, ID>,
}

impl<'scope, 'w, 'd, T: net::Transport, W: wire::Spec, ID: Identity>
    Connect<'scope, 'w, 'd, T, W, ID>
{
    pub(super) fn new(host: &'scope client::Port<'w, 'd, T, W, ID>, addr: T::Addr) -> Self {
        Self {
            host,
            stage: Stage::Init(addr),
        }
    }
}

impl<T: net::Transport, W: wire::Spec, ID: Identity> Drop for Connect<'_, '_, '_, T, W, ID> {
    fn drop(&mut self) {
        if let Stage::Ticket(slot) = &mut self.stage
            && let Some(lease) = slot.take()
            && let mailbox::Cancellation::Settled(outcome) = lease.cancel()
        {
            self.host.reclaim(outcome);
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
        let ticket = match &mut this.stage {
            Stage::Ticket(ticket) => ticket,
            Stage::Init(addr) => {
                let vacant = match this.host.pending.try_reserve() {
                    Ok(vacant) => vacant,
                    Err(error) => {
                        this.stage = Stage::Ticket(None);
                        return task::Poll::Ready(Err(client::ConnectError::Mailbox(error)));
                    }
                };
                let target = attempt::StreamTarget::new(addr, option::Set::EMPTY);
                this.stage = Stage::Ticket(None);
                let wake = admit.into_context().completion();
                this.stage = Stage::Ticket(Some(vacant.start((), target, Some(wake))));
                return task::Poll::Pending;
            }
        };
        let (outcome, lease) = task::ready!(admit.poll_slot(Pin::new(ticket)));
        let error = match outcome {
            client::Outcome::Connected(conn) => {
                let io = Io::new(&this.host.conns, conn);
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
