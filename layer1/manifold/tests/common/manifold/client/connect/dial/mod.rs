use std::task;

use dope_core::executor::root;
use dope_manifold::client::attempt::queue::mailbox;
use dope_net::tcp::Tcp;

pub mod empty;

pub struct Cancellation<'source, 'd> {
    pub(crate) lease: Option<mailbox::Lease<'source, 'd, Tcp, (), ()>>,
}

impl<'d> root::Root<'d> for Cancellation<'_, 'd> {
    type Output = ();

    fn poll(context: root::Context<'_, 'd, Self>) -> task::Poll<()> {
        let (root, _, _, _) = context.into_parts();
        if let Some(lease) = root.get_mut().lease.take() {
            let _ = lease.cancel();
        }
        task::Poll::Ready(())
    }
}
