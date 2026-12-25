use crate::{
    ask::{self, part},
    resource,
};
use dope::{file::path, queue};
use dope_manifold::{
    conn,
    desk::{self, disk},
    worker,
};
use dope_sys::{kernel, ring};
use std::{mem, num, rc};

type Asks<S> = ask::Asked<ask::Ask<crate::file::Pool, S, ask::Any>>;

/// who does the work for files and sockets: 32 things at a time, the rest wait in line
#[derive(Clone, Copy)]
pub struct Disk(ask::Handle<crate::file::Pool>);

impl Disk {
    /// a page of what lies at `offset`, or of what comes next where nothing has a place
    pub(crate) fn read(
        self,
        own: &rc::Rc<dope::file::File>,
        offset: u64,
        most: u32,
    ) -> Asks<crate::file::Page> {
        let (file, most) = (own.clone(), most.min(crate::file::Pool::PAGE as u32));
        let work = disk::Work::Read { file, offset, most };
        self.0.ask(work, crate::file::Page)
    }

    pub(crate) fn write<B: AsRef<[u8]>>(
        self,
        own: &rc::Rc<dope::file::File>,
        offset: u64,
        bytes: B,
    ) -> part::Values<Asks<crate::file::Text<B>>> {
        let file = own.clone();
        let work = disk::Work::Write { file, offset };
        self.0.ask(work, crate::file::Text(bytes)).into_owned()
    }

    pub(crate) fn act<T: crate::file::Given>(
        self,
        work: disk::Work,
    ) -> part::Values<Asks<crate::file::Act<T>>> {
        use std::marker::PhantomData;
        self.0.ask(work, crate::file::Act(PhantomData)).into_owned()
    }

    /// until it survives the end of the system
    pub(super) fn sync(
        self,
        own: &rc::Rc<dope::file::File>,
        kind: dope_sys::file::Sync,
    ) -> part::Values<Asks<crate::file::Act<()>>> {
        let file = own.clone();
        self.act(disk::Work::Sync { file, kind })
    }

    #[dope_gen::fiber(crate = crate)]
    pub(super) async fn open(
        self,
        folder: &rc::Rc<dope::file::File>,
        name: path::Relative<'_>,
        how: dope::file::How,
    ) -> Result<rc::Rc<dope::file::File>, crate::file::Fault> {
        loop {
            use dope_sys::file::Open;
            let (dir, name) = (folder.clone(), Some(name.into()));
            let work = disk::Work::Open { dir, name, how };
            match self.act::<dope::file::File>(work).await {
                Ok(own) => return Ok(own.into()),
                // a folder on the way was renamed at that moment
                Err(crate::file::Fault::File(Open::Failed(kernel::Error::EAGAIN))) => {}
                Err(fault) => return Err(fault),
            }
        }
    }
}

impl resource::Resource for Disk {
    type Config<'a> = ();
    type Error = kernel::Error;
    type Store = Option<queue::Room>;
    type Bed<'d> = mem::MaybeUninit<ask::Port<'d, crate::file::Pool>>;
    type Part<'d> = &'d ask::Port<'d, crate::file::Pool>;
    type Door<'d, I> = &'d mut Option<queue::Room>;
    type Asks<'d, I, const J: usize> = [ask::Place<'d, crate::file::Pool, I>; J];

    fn disk(&self) -> Option<Self> {
        Some(*self)
    }

    fn rows((): (), _: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Ok(0)
    }

    fn open<'d, P, I>(
        (): (),
        site: resource::Site<'_, 'd, P>,
        pages: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<resource::Opened<'d, Self, I>, kernel::Error> {
        use dope_manifold::desk::Desk;
        let salt = site.salt();
        let (desk, _) = Desk::open(site.region, 1, salt, ());
        let port = bed.write(ask::Port::new(site.gate, desk));
        Ok(resource::Opened {
            handle: Self(port.handle(site.at)),
            part: port,
            door: pages,
        })
    }
}

impl<'d, N, H, I> resource::Mount<'d, N, H, I> for Disk
where
    N: worker::Nat,
    H: desk::Lend<'d, crate::file::Pool, I>,
{
    type Place = [mem::MaybeUninit<dope::file::Job<queue::Loan<'d, (), queue::Page<'d>>>>;
        crate::file::Pool::JOBS];
    type Kinds = disk::Disk<'d, crate::file::Pool, H, N, I>;

    fn mount<K: ring::raw::Kernel>(
        room: Self::Door<'d, I>,
        jobs: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        use dope_manifold::desk::disk::Files as _;
        use std::num::NonZeroU32;
        const ROWS: NonZeroU32 = NonZeroU32::MIN.saturating_add(crate::file::Pool::JOBS as u32 - 1);
        let lease = ring.lease().ok_or(conn::Miss::Field)?;
        let gate = ring.lease().ok_or(conn::Miss::Field)?;
        let pages = crate::file::Pool::room(ROWS).map_err(conn::Miss::Pool)?;
        let pages = room.insert(pages).lane(gate).1;
        disk::Disk::new(ROWS, lease, jobs, pages, host)
    }
}
