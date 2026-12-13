use std::{mem, num};

use dope::manifold::network::wire::domain;
use dope::net;
use o3::{base::num::bounded, buffer::pool};

use crate::{staging, tls::SendWidth};

const DEFAULT_STAGED_RECORDS: usize = 64;
const MAX_STAGED_RECORDS: u32 = u32::MAX - 1;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Staged { actual: usize, maximum: usize },
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Staged(bounded::raw::U32<0, MAX_STAGED_RECORDS>);

impl Staged {
    pub const fn fixed<const COUNT: u32>() -> Self {
        Self(bounded::raw::U32::exact::<COUNT>())
    }
}

impl TryFrom<usize> for Staged {
    type Error = Error;

    fn try_from(actual: usize) -> Result<Self, Self::Error> {
        match bounded::raw::U32::from_usize(actual) {
            Some(count) => Ok(Self(count)),
            None => Err(Error::Staged {
                actual,
                maximum: MAX_STAGED_RECORDS as usize,
            }),
        }
    }
}

pub(in crate::tls) fn pools(
    staged: Option<Staged>,
    send: num::NonZero<usize>,
    limits: domain::Limits,
) -> Result<(pool::Layout, SendWidth), net::Resource> {
    let cap = limits.connections.nonzero();
    let held = match staged {
        Some(staged) => staged.0.into_usize(),
        None => DEFAULT_STAGED_RECORDS
            .min(cap.get())
            .max(limits.resident.into_raw().div_ceil(staging::MAX_PLAINTEXT)),
    };
    let recv = pool::Layout::new(held + 1, staging::MAX_PLAINTEXT).map_err(|cause| {
        net::Resource::BufferLayout(net::BufferLayout {
            kind: net::BufferKind::Receive,
            cause,
        })
    })?;
    let send = SendWidth::new(send.min(cap).get()).map_err(|cause| {
        net::Resource::BufferLayout(net::BufferLayout {
            kind: net::BufferKind::Send,
            cause,
        })
    })?;
    Ok((recv, send))
}

const _: () = assert!(mem::size_of::<Staged>() == mem::size_of::<u32>());
const _: () = assert!(staging::MAX_PLAINTEXT > 1);
