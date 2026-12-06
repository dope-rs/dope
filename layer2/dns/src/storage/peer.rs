use std::mem;

use dope::{
    core::driver::{
        route::Identity,
        schedule::{app, clock},
    },
    manifold::client::app::request,
};
use o3::base::cell::region;

use crate::{
    lookup::error,
    storage::queries::{
        self, index, receive,
        stream::{Frame, Submission},
    },
    wire::{response, tx},
};

#[derive(Clone, Copy)]
#[repr(C)]
pub(crate) struct Peer<'a, 's, 'd, const LANES: usize, const N: usize> {
    pub(super) owner: &'a queries::Queries<'s, 'd, LANES, N>,
    pub(super) index: index::Server,
}

impl<'a, 's, 'd, const LANES: usize, const N: usize> Peer<'a, 's, 'd, LANES, N> {
    pub(crate) fn submit<ID: Identity>(
        self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        now: clock::Moment<'d>,
        id: tx::Id,
        requests: &mut request::Requests<'_, '_, 'd, Frame, ID>,
        blocked: &mut bool,
    ) -> Submission {
        self.owner
            .submit(token, now.into_raw(), self.index, id, requests, blocked)
    }

    pub(crate) fn status(
        self,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> queries::StreamStatus {
        queries::StreamStatus::read(self.owner, token, self.index)
    }

    pub(crate) fn try_recv<'packet>(
        self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        frame: &'packet [u8],
        now: clock::Moment<'d>,
    ) -> Result<queries::StreamStatus, error::Packet> {
        let msg = response::Decoder::try_new(frame)?;
        Ok(receive::stream(
            self.owner,
            token,
            self.index,
            msg,
            now.into_raw(),
        ))
    }

    pub(crate) fn retire(
        self,
        token: &mut region::Token<region::Identity<'d, 1>>,
        end: queries::Retirement,
        now: clock::Moment<'d>,
        work: app::Work<'_, 'd>,
        branches: &mut index::Retirement<LANES>,
    ) -> queries::RetireStream {
        self.owner
            .retire(token, self.index, end, now.into_raw(), work, branches)
    }
}

const _: () =
    assert!(mem::size_of::<Peer<'static, 'static, 'static, 1, 1>>() == mem::size_of::<usize>() * 2);
