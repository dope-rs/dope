use crate::network::listener::sealed::Arena;
use crate::network::{
    conn::setup::Native,
    listener::{self, handler::Disposition, writer::state},
    wire::{
        self,
        send::reclaim::{Completion as _, Proof},
    },
};
use dope_core::{driver::route::Identity, io::socket::msg};
use dope_net::link::egress::data;
use o3::base::cell::region;
use std::{mem, ops::ControlFlow};

mod flights;
pub(in crate::network::listener) mod geometry;

pub(in crate::network) use flights::Submission;
pub(in crate::network::listener) use flights::{Direct, DirectSlot};

pub(in crate::network::listener) const WRITE_BUF_CAP: usize = 16 * 1024;

pub(in crate::network::listener) fn complete<'a, 'w, 'd: 'w, ID, W, B, K>(
    send: &mut state::Send<'d, ID, B, K>,
    credit: <W::SendStorage<'w> as Proof>::Completed,
    arena: &'a mut Arena<'d, ID, B, K, impl Native<'d>>,
    token: &mut region::Token<region::Identity<'d, 1>>,
) -> Option<(Disposition, Option<listener::Body<'a, B, K>>)>
where
    ID: Identity,
    W: wire::Spec + 'w,
    B: data::Payload<'d>,
    K: Copy,
{
    let state::State::Direct(direct) = &mut send.state else {
        return Some((Disposition::Closed, None));
    };
    let failure = match &mut direct.progress {
        Ok(active) => match credit.direct() {
            Some(bytes) => match active.sent.try_advance(bytes) {
                Ok(ControlFlow::Continue(())) => return None,
                Ok(ControlFlow::Break(())) => None,
                Err(error) => Some(state::exceeded(&active.sent, error)),
            },
            None if !active.sent.is_empty() => return None,
            None => None,
        },
        Err(error) => Some(*error),
    };
    let kind = if failure.is_some() {
        Disposition::Closed
    } else {
        Disposition::Sent
    };
    let result = DirectSlot::release(send, arena, kind, token);
    if let Some(error) = failure {
        send.state = state::State::Failed(error);
    }
    Some(result)
}

const _: () = {
    use crate::network::listener::Prefix;
    use dope_core::driver::route::KeyTag;
    assert!(
        mem::size_of::<listener::Frame>()
            == WRITE_BUF_CAP
                + mem::size_of::<usize>()
                + mem::size_of::<msg::Storage<{ listener::IOV_CAP }>>()
    );
    assert!(mem::size_of::<Prefix<'_, KeyTag<0>>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Prefix<'_, KeyTag<0>>>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<listener::Inline>() == WRITE_BUF_CAP + mem::size_of::<usize>());
};
