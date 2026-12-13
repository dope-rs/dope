use std::{
    cell::Cell,
    mem::{ManuallyDrop, MaybeUninit},
    os::fd::OwnedFd,
};

use dope_sys::{
    engine::admit,
    io::{
        file::{self, Complete as _, metadata, native},
        reactor::event::{Report, kind},
    },
};
use o3::{
    alloc::{self, tail},
    buffer,
    depot::queue::indexed::fifo::resident::{self, Domain, Loan},
    mem::{Rejected, Return, slot::Borrow},
};

use crate::{
    Backend, Errno,
    driver::{
        self,
        life::finish::Finish,
        result::SubmitError,
        retained::flight::{self, Flight},
        route,
    },
    io::{
        event::{Entry, Member},
        fs::{self, Dir, File, Len, OpenRequest, Watch, submit::Watching},
        transfer,
    },
    ring,
};

type Authority = admit::Authority<ring::Host>;
type Event<'e, 'd, K, V, S> = Member<'e, 'd, Entry<'d, K, Result<V, Errno>>, S>;
type Matched<P, M, G, V> = Result<(G, Result<V, Errno>), (P, M)>;
type Open<'e, 'd, S> = Event<'e, 'd, kind::Open, OwnedFd, S>;
type Sync<'e, 'd, S> = Event<'e, 'd, kind::Sync, (), S>;
type Read<'e, 'd, S> = Event<'e, 'd, kind::Read, transfer::Len, S>;
type Written<'e, 'd, S> = Event<'e, 'd, kind::Write, transfer::Len, S>;

pub(crate) struct Complete<A>(A);

impl<A> Complete<A> {
    pub(crate) fn into_inner(self) -> A {
        self.0
    }

    fn issue(self, host: &Authority) -> admit::Issued<(), (), A> {
        host.issue(ring::Grant::completed(self))
    }
}

#[must_use]
pub struct Pending<'d, G, K: kind::Flight> {
    flight: Flight<'d, K>,
    host: Authority,
    grant: G,
}

impl<'d, G, K: kind::Flight> Pending<'d, G, K> {
    pub(super) fn new(
        reserved: flight::raw::Reserved<'_, 'd, K>,
        host: Authority,
        grant: G,
    ) -> Self {
        Self {
            flight: reserved.into(),
            host,
            grant,
        }
    }

    pub fn try_cancel(
        &self,
        driver: &mut driver::Local<'d>,
    ) -> Result<admit::Cancelled, admit::Error<crate::CancelRejection>> {
        self.flight.try_cancel(driver)
    }

    pub fn finish(self, _: &Finish<'_, 'd, impl Report<Event = crate::Reported>>) -> G {
        self.grant
    }

    fn matched<'e, V, S: route::Selection>(
        self,
        member: Event<'e, 'd, K, V, S>,
    ) -> Matched<Self, Event<'e, 'd, K, V, S>, Self, V> {
        if !self.flight.matches(member.get().token()) {
            return Err((self, member));
        }
        let (entry, _) = member.take();
        Ok((self, entry.into_parts().1))
    }
}

pub struct Directory(File);

impl Directory {
    pub fn try_into_dir(self) -> Result<Dir, alloc::Exhausted> {
        Dir::try_new(self.0.into())
    }
}

impl<'d, 'p, B> Pending<'d, Borrow<'p, B>, kind::Open> {
    pub fn complete<'e, S: route::Selection>(
        self,
        member: Open<'e, 'd, S>,
    ) -> Matched<Self, Open<'e, 'd, S>, Borrow<'p, B>, File> {
        let (pending, result) = self.matched(member)?;
        Ok((pending.grant, result.map(File::from)))
    }
}

impl<'d, 'p, B> Pending<'d, Borrow<'p, B>, kind::Write> {
    pub fn complete<'e, S: route::Selection>(
        self,
        member: Written<'e, 'd, S>,
    ) -> Matched<Self, Written<'e, 'd, S>, Borrow<'p, B>, transfer::Len> {
        let (pending, result) = self.matched(member)?;
        Ok((pending.grant, result))
    }
}

impl<'d, 'p, B> Pending<'d, Borrow<'p, B>, kind::Sync> {
    pub fn complete<'e, S: route::Selection>(
        self,
        member: Sync<'e, 'd, S>,
    ) -> Matched<Self, Sync<'e, 'd, S>, Borrow<'p, B>, ()> {
        let (pending, result) = self.matched(member)?;
        Ok((pending.grant, result))
    }
}

type Opening<'p, D, T, O, N> = Loan<'p, D, OpenRequest<T>, O, N>;

impl<'d, 'p, D: Domain, O, N> Pending<'d, Opening<'p, D, File, O, N>, kind::Open> {
    pub fn complete<'e, S: route::Selection>(
        self,
        member: Open<'e, 'd, S>,
    ) -> Matched<Self, Open<'e, 'd, S>, Opening<'p, D, File, O, N>, File> {
        let (pending, result) = self.matched(member)?;
        Ok((pending.grant, result.map(File::from)))
    }
}

impl<'d, 'p, D: Domain, O, N> Pending<'d, Opening<'p, D, Dir, O, N>, kind::Open> {
    pub fn complete<'e, S: route::Selection>(
        self,
        member: Open<'e, 'd, S>,
    ) -> Matched<Self, Open<'e, 'd, S>, Opening<'p, D, Dir, O, N>, Directory> {
        let (pending, result) = self.matched(member)?;
        Ok((pending.grant, result.map(|file| Directory(file.into()))))
    }
}

type Reading<'p, D, R, O> = Loan<'p, D, fs::Read<R>, O>;
type Watched<'p, D, R, O> = Result<
    (
        resident::Replace<'p, D, resident::Return<Batch<R>>>,
        Batch<R>,
    ),
    (Watching<'p, D, R, O>, Errno),
>;

pub struct Batch<R: Return>(fs::Read<R, Watch, ()>, Authority);

impl<R: Return<Item: buffer::raw::Target>> Batch<R> {
    pub fn into_parts(self) -> (Watch, buffer::raw::Output<R>, ()) {
        self.0.into_parts()
    }

    pub fn events(&self) -> <Backend as native::Dir>::Events<'_> {
        let fs::Read(watch, output, ()) = &self.0;
        let issued = Complete(output.initialized().into_inner()).issue(&self.1);
        <Backend as native::Dir>::watch_events(watch, issued.into())
    }
}

impl<'d, 'p, D: Domain, F, R: Return<Item: buffer::raw::Target>, P, O, N>
    Pending<'d, Loan<'p, D, fs::Read<R, F, P>, O, N>, kind::Read>
{
    fn read<'e, S: route::Selection>(
        self,
        member: Read<'e, 'd, S>,
    ) -> Matched<Self, Read<'e, 'd, S>, Self, transfer::Len> {
        let (mut pending, result) = self.matched(member)?;
        if let Ok(amount) = result
            && let Some(count) = amount.nonzero()
        {
            let output = &mut pending.grant.get_mut().1;
            Complete((output, count.widen()))
                .issue(&pending.host)
                .complete();
        }
        Ok((pending, result))
    }
}

impl<'d, 'p, D: Domain, R: Return<Item: buffer::raw::Target>, O>
    Pending<'d, Reading<'p, D, R, O>, kind::Read>
{
    pub fn complete<'e, S: route::Selection>(
        self,
        member: Read<'e, 'd, S>,
    ) -> Matched<Self, Read<'e, 'd, S>, Reading<'p, D, R, O>, transfer::Len> {
        let (pending, result) = self.read(member)?;
        Ok((pending.grant, result))
    }
}

impl<'d, 'p, D: Domain, R: Return<Item: buffer::raw::Target>, O>
    Pending<'d, Watching<'p, D, R, O>, kind::Read>
{
    pub fn complete<'e, S: route::Selection>(
        self,
        member: Read<'e, 'd, S>,
    ) -> Result<Watched<'p, D, R, O>, (Self, Read<'e, 'd, S>)> {
        let (pending, result) = self.read(member)?;
        Ok(match result {
            Ok(_) => {
                let (input, finish) = pending.grant.advance();
                Ok((finish, Batch(input, pending.host)))
            }
            Err(error) => Err((pending.grant, error)),
        })
    }
}

type Output = <Backend as file::File>::Metadata;
type Node = ManuallyDrop<tail::raw::Block<Link, MaybeUninit<()>>>;
type Stat = Result<(file::Kind, Len), metadata::Error>;
type Meta = Result<(file::Kind, Len, Option<metadata::Identity>), metadata::Error>;

struct Link {
    output: Output,
    next: Option<Node>,
}

#[derive(Default)]
pub struct Scratch(Cell<Option<Node>>);

pub struct Inspect<G>(G, Node);

#[derive(Debug)]
pub enum InspectError {
    Allocate(alloc::Exhausted),
    Submit(SubmitError),
}

impl Scratch {
    pub(super) fn try_take<G>(&self, grant: G) -> Result<Inspect<G>, Rejected<G, InspectError>> {
        let block = if let Some(mut block) = self.0.take() {
            self.0.set(block.header_mut().next.take());
            block
        } else {
            match tail::Plan::<Link, ()>::fixed::<0>().try_allocate() {
                Ok(block) => ManuallyDrop::new(block.init(Link {
                    output: Output::UNINIT,
                    next: None,
                })),
                Err(error) => return Err(Rejected::new(grant, InspectError::Allocate(error))),
            }
        };
        Ok(Inspect(grant, block))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let mut next = self.0.take();
        while let Some(node) = next {
            next = ManuallyDrop::into_inner(node).header_mut().next.take();
        }
    }
}

impl<G> Inspect<G> {
    pub(super) fn parts(&mut self) -> (&G, &mut Output) {
        (&self.0, &mut self.1.header_mut().output)
    }

    pub fn release(mut self, pool: &Scratch) -> G {
        self.1.header_mut().next = pool.0.take();
        pool.0.set(Some(self.1));
        self.0
    }
}

impl<'d, G> Pending<'d, Inspect<G>, kind::Sync> {
    fn measured(&mut self) -> admit::Issued<(), (), &Output> {
        Complete(&self.grant.1.header_mut().output).issue(&self.host)
    }

    pub fn stat<'e, S: route::Selection>(
        self,
        member: Sync<'e, 'd, S>,
        pool: &Scratch,
    ) -> Matched<Self, Sync<'e, 'd, S>, G, Stat> {
        let (mut pending, result) = self.matched(member)?;
        let value = result
            .map(|()| Output::try_kind_len(pending.measured()).map(|(kind, len)| (kind, Len(len))));
        Ok((pending.grant.release(pool), value))
    }

    pub fn metadata<'e, S: route::Selection>(
        self,
        member: Sync<'e, 'd, S>,
        pool: &Scratch,
    ) -> Matched<Self, Sync<'e, 'd, S>, G, Meta> {
        let (mut pending, result) = self.matched(member)?;
        let value = result.map(|()| {
            Output::try_result(pending.measured()).map(|(kind, len, id)| (kind, Len(len), id))
        });
        Ok((pending.grant.release(pool), value))
    }
}
