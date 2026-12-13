use std::{mem, num::NonZero, ops::ControlFlow};

use dope::manifold::service::address::Set;
use o3::{alloc::array, mem::slot};

use crate::{
    lookup::error,
    query::{answer::reply, family},
    wire::{packet, packet::sealed::Answers, records},
};

const MAX_RECORDS: usize = u32::BITS as usize;

#[derive(Clone, Copy)]
pub(in crate::wire) struct Edge<'id> {
    owner: packet::Name<'id>,
    target: packet::Name<'id>,
    ttl: u32,
}

#[derive(Clone, Copy)]
enum Current<'id> {
    Expected(packet::Name<'id>),
    Wire(packet::Name<'id>),
}

impl<'id> Current<'id> {
    fn matches(
        self,
        packet: packet::Bound<'_, 'id>,
        actual: packet::Name<'id>,
        expected: &crate::host::Name,
    ) -> Result<bool, error::Malformed> {
        match self {
            Self::Expected(question) => packet.eq_host(actual, question, expected),
            Self::Wire(name) => packet.eq_name(actual, name),
        }
        .map_err(error::Malformed::Packet)
    }
}

pub(in crate::wire) struct Chain<'storage, 'id> {
    edges: array::raw::Fill<slot::Vacant<'storage, [Edge<'id>; MAX_RECORDS]>>,
}

impl<'storage, 'id> Chain<'storage, 'id> {
    pub(super) fn new(storage: &'storage mut mem::MaybeUninit<[Edge<'id>; MAX_RECORDS]>) -> Self {
        Self {
            edges: array::raw::Fill::new(slot::Vacant::new(storage)),
        }
    }

    pub(in crate::wire) fn push(
        self,
        record: packet::Record<'id>,
        target: packet::Name<'id>,
    ) -> Result<Self, NonZero<u16>> {
        let ControlFlow::Continue(vacant) = self.edges.next() else {
            return Err(NonZero::<u16>::MIN.saturating_add(MAX_RECORDS as u16));
        };
        Ok(Self {
            edges: vacant.insert(Edge {
                owner: record.owner(),
                target,
                ttl: record.ttl(),
            }),
        })
    }

    fn edge(&self, mask: &mut u32) -> Option<(u32, &Edge<'id>)> {
        let index = mask.lowest_one()?;
        let edge = self.edges.as_slice().get(index as usize)?;
        let bit = 1 << index;
        *mask ^= bit;
        Some((bit, edge))
    }

    fn follow(
        &self,
        packet: packet::Bound<'_, 'id>,
        question: (packet::Name<'id>, &crate::host::Name),
    ) -> Result<Result<(Current<'id>, u32, reply::Hops), usize>, error::Malformed> {
        let (qname, name) = question;
        let mut owner = Current::Expected(qname);
        let mut ttl = u32::MAX;
        let mut hops = reply::Hops::ZERO;
        if !self.edges.as_slice().is_empty() {
            let mut unused = u32::MAX;
            let mut path = 0;
            let exceeded = 'chain: loop {
                let mut next: Option<Edge<'id>> = None;
                let mut pending = unused;
                while let Some((bit, edge)) = self.edge(&mut pending) {
                    if owner.matches(packet, edge.owner, name)? {
                        unused ^= bit;
                        match &mut next {
                            Some(first) => {
                                if !packet
                                    .eq_name(first.target, edge.target)
                                    .map_err(error::Malformed::Packet)?
                                {
                                    return Err(error::Malformed::AliasConflict);
                                }
                                first.ttl = first.ttl.min(edge.ttl);
                            }
                            None => {
                                path |= bit;
                                next = Some(*edge);
                            }
                        }
                    }
                }
                let Some(edge) = next else {
                    while let Some((_, prior)) = self.edge(&mut path) {
                        if owner.matches(packet, prior.owner, name)? {
                            break 'chain Some(reply::MAX_ALIAS_HOPS + 1);
                        }
                    }
                    break None;
                };
                hops = match hops.advance() {
                    Ok(hops) => hops,
                    Err(actual) => break Some(actual),
                };
                ttl = ttl.min(edge.ttl);
                owner = Current::Wire(edge.target);
            };
            if let Some(actual) = exceeded {
                return Ok(Err(actual));
            }
        }
        Ok(Ok((owner, ttl, hops)))
    }

    pub(super) fn resolve<'packet, F: family::Address, const N: usize>(
        &self,
        packet: packet::Bound<'packet, 'id>,
        answers: Answers<'id>,
        question: (packet::Name<'id>, &crate::host::Name),
    ) -> Result<reply::Reply<'packet, F, N>, error::Malformed> {
        let (owner, ttl, hops) = match self.follow(packet, question)? {
            Ok(end) => end,
            Err(actual) => {
                return Ok(reply::Reply::Malformed(error::Malformed::AliasHops {
                    actual,
                    maximum: reply::MAX_ALIAS_HOPS,
                }));
            }
        };
        let (_, name) = question;
        let mut values = Set::<F, N>::default();
        let mut min = ttl;
        for record in answers.records(packet) {
            if record.is_in(F::VERSION.kind()) {
                if !owner.matches(packet, record.owner(), name)? {
                    continue;
                }
                let address =
                    F::try_decode(record.data.slice(packet)).map_err(error::Malformed::Address)?;
                if let Err(err) = values.try_insert(address) {
                    return Ok(reply::Reply::Capacity { actual: err.index });
                }
                min = min.min(record.ttl());
            } else if !record.is_in(records::Kind::CNAME) {
                owner.matches(packet, record.owner(), name)?;
            }
        }
        if !values.as_slice().is_empty() {
            return Ok(reply::Reply::Addresses {
                values,
                ttl: min,
                alias_hops: hops,
            });
        }
        match owner {
            Current::Expected(_) => Ok(reply::Reply::NoData),
            Current::Wire(name) => Ok(reply::Reply::Alias {
                name: packet.expand(name).map_err(error::Malformed::Packet)?,
                ttl,
                hops,
            }),
        }
    }
}

pub(super) fn overflow(actual: NonZero<u16>) -> error::Malformed {
    error::Malformed::AliasRecords {
        actual: usize::from(actual.get()),
        maximum: MAX_RECORDS,
    }
}

const _: () = {
    assert!(MAX_RECORDS < u16::MAX as usize);
    assert!(mem::size_of::<Edge<'static>>() == 12);
    assert!(!mem::needs_drop::<Edge<'static>>());
};
