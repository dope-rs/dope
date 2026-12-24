use crate::{
    ask::{self, part},
    resource,
};
use dope::queue;
use dope_manifold::{
    conn,
    desk::{self, disk},
    worker,
};
use dope_sys::{kernel, ring};
use std::{mem, num, ops, rc};

type Act<'n, T, P, const K: usize, const JOBS: usize, const PAGE: usize> = part::Values<
    ask::Asked<ask::Ask<crate::file::Jobs<JOBS, PAGE>, crate::file::Pieces<'n, T, P, K>, ask::Any>>,
>;
type Bare<'n, T, const JOBS: usize, const PAGE: usize> = Act<'n, T, ask::Bare, 0, JOBS, PAGE>;

/// the files of a worker: `JOBS` at a time, in pages of `PAGE` bytes
#[derive(Clone, Copy)]
pub struct Files<const JOBS: usize, const PAGE: usize>(ask::Handle<crate::file::Jobs<JOBS, PAGE>>);

impl<const JOBS: usize, const PAGE: usize> From<ask::Handle<crate::file::Jobs<JOBS, PAGE>>>
    for Files<JOBS, PAGE>
{
    fn from(to: ask::Handle<crate::file::Jobs<JOBS, PAGE>>) -> Self {
        Self(to)
    }
}

impl<const JOBS: usize, const PAGE: usize> resource::Resource for Files<JOBS, PAGE> {
    type Config<'a> = ();
    type Error = kernel::Error;
    type Store = Option<queue::Room>;
    type Bed<'d> = mem::MaybeUninit<ask::Port<'d, crate::file::Jobs<JOBS, PAGE>>>;
    type Part<'d> = &'d ask::Port<'d, crate::file::Jobs<JOBS, PAGE>>;
    type Door<'d, I> = &'d mut Option<queue::Room>;
    type Asks<'d, I, const J: usize> = [ask::Place<'d, crate::file::Jobs<JOBS, PAGE>, I>; J];

    fn rows((): (), _: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Ok(0)
    }

    fn open<'d, P, I>(
        (): (),
        site: resource::Site<'_, 'd, P>,
        pages: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<resource::Opened<'d, Self, I>, Self::Error> {
        use dope_manifold::desk::Desk;
        let salt = site.salt();
        let (desk, _) = Desk::open(site.region, 1, salt, ());
        let port = bed.write(ask::Port::new(site.gate, desk));
        Ok(resource::Opened {
            handle: port.handle(site.at).into(),
            part: port,
            door: pages,
        })
    }
}

impl<'d, N, H, I, const JOBS: usize, const PAGE: usize> resource::Mount<'d, N, H, I>
    for Files<JOBS, PAGE>
where
    N: worker::Nat,
    H: desk::Lend<'d, crate::file::Jobs<JOBS, PAGE>, I>,
{
    type Place = [mem::MaybeUninit<dope::file::Job<queue::Loan<'d, (), queue::Page<'d>>>>; JOBS];
    type Kinds = disk::Disk<'d, crate::file::Jobs<JOBS, PAGE>, H, N, I>;

    fn mount<K: ring::raw::Kernel>(
        room: Self::Door<'d, I>,
        jobs: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        use dope_manifold::desk::disk::Files as _;
        let depth = crate::file::Jobs::<JOBS, PAGE>::ROWS;
        let lease = ring.lease().ok_or(conn::Miss::Field)?;
        let gate = ring.lease().ok_or(conn::Miss::Field)?;
        let pages = crate::file::Jobs::<JOBS, PAGE>::room(depth).map_err(conn::Miss::Pool)?;
        let pages = room.insert(pages).lane(gate).1;
        disk::Disk::new(depth, lease, jobs, pages, host)
    }
}

impl<const JOBS: usize, const PAGE: usize> Files<JOBS, PAGE> {
    fn act<'n, T, P, const K: usize>(
        self,
        work: disk::Work,
        pieces: [&'n [u8]; K],
    ) -> Act<'n, T, P, K, JOBS, PAGE>
    where
        T: crate::file::Given,
        P: ask::Up<
                crate::file::Jobs<JOBS, PAGE>,
                crate::file::Pieces<'n, T, P, K>,
                crate::file::Fault,
            >,
    {
        let pieces = crate::file::Pieces::new(pieces);
        self.0.ask(work, pieces).into_owned()
    }

    /// up to `most` bytes from `offset`, at most one page, fewer at the end of the file
    pub fn read(
        self,
        file: &rc::Rc<dope::file::File>,
        offset: u64,
        most: u32,
    ) -> ask::Asked<ask::Ask<crate::file::Jobs<JOBS, PAGE>, crate::file::Bytes, ask::Any>> {
        let (file, most) = (file.clone(), most.min(PAGE as u32));
        self.0
            .ask(disk::Work::Read { file, offset, most }, crate::file::Bytes)
    }

    /// copies a range of the file into the output, page by page
    pub fn copy(
        self,
        file: &rc::Rc<dope::file::File>,
        range: ops::Range<u64>,
    ) -> crate::file::Copying<JOBS, PAGE> {
        crate::file::Copying::new(self.0, file.clone(), range)
    }

    /// `bytes` of one page at most
    pub fn write<'n>(
        self,
        file: &rc::Rc<dope::file::File>,
        offset: u64,
        bytes: &'n [u8],
    ) -> Act<'n, (), ask::Noted, 1, JOBS, PAGE> {
        let file = file.clone();
        self.act(disk::Work::Write { file, offset }, [bytes])
    }

    /// what comes next, waited for, at most one page: of a tun one packet, nothing at the end
    pub fn next(
        self,
        device: &crate::file::Device,
        most: u32,
    ) -> ask::Asked<ask::Ask<crate::file::Jobs<JOBS, PAGE>, crate::file::Bytes, ask::Any>> {
        self.read(&device.0, 0, most)
    }

    /// `bytes` of one page at most, until the device has taken all of them
    pub fn put<'n>(
        self,
        device: &crate::file::Device,
        bytes: &'n [u8],
    ) -> Act<'n, (), ask::Noted, 1, JOBS, PAGE> {
        self.write(&device.0, 0, bytes)
    }

    /// the same for a part of a message that is held by the question alone
    pub(super) fn part(
        self,
        device: &crate::file::Device,
        whole: crate::file::Whole,
    ) -> part::Values<
        ask::Asked<ask::Ask<crate::file::Jobs<JOBS, PAGE>, crate::file::Whole, ask::Any>>,
    > {
        let file = device.0.clone();
        self.0
            .ask(disk::Work::Write { file, offset: 0 }, whole)
            .into_owned()
    }

    /// a line for the worker's log
    pub fn warn<'n>(self, line: String) -> Bare<'n, (), JOBS, PAGE> {
        self.act(disk::Work::Warn(line), [])
    }

    pub fn sync<'n>(
        self,
        file: &rc::Rc<dope::file::File>,
        kind: dope_sys::file::Sync,
    ) -> Bare<'n, (), JOBS, PAGE> {
        let file = file.clone();
        self.act(disk::Work::Sync { file, kind }, [])
    }

    pub fn open<'n>(
        self,
        dir: &rc::Rc<dope::file::File>,
        name: impl Into<std::ffi::CString>,
        how: dope::file::How,
    ) -> Bare<'n, dope::file::File, JOBS, PAGE> {
        let (dir, name) = (dir.clone(), Some(name.into()));
        self.act(disk::Work::Open { dir, name, how }, [])
    }

    /// a new file without a name, until it is linked
    pub fn stage<'n>(
        self,
        dir: &rc::Rc<dope::file::File>,
        mode: u32,
    ) -> Bare<'n, dope::file::File, JOBS, PAGE> {
        let (dir, name, how) = (dir.clone(), None, dope::file::How::stage(mode));
        self.act(disk::Work::Open { dir, name, how }, [])
    }

    pub fn link<'n>(
        self,
        file: &rc::Rc<dope::file::File>,
        dir: &rc::Rc<dope::file::File>,
        name: impl Into<std::ffi::CString>,
    ) -> Bare<'n, (), JOBS, PAGE> {
        let (file, dir, name) = (file.clone(), dir.clone(), name.into());
        self.act(disk::Work::Link { file, dir, name }, [])
    }

    pub fn rename<'n>(
        self,
        dir: &rc::Rc<dope::file::File>,
        from: impl Into<std::ffi::CString>,
        to: impl Into<std::ffi::CString>,
        kind: dope_sys::file::Rename,
    ) -> Bare<'n, (), JOBS, PAGE> {
        let (dir, names) = (dir.clone(), [from.into(), to.into()]);
        self.act(disk::Work::Rename { dir, names, kind }, [])
    }

    pub fn remove<'n>(
        self,
        dir: &rc::Rc<dope::file::File>,
        name: impl Into<std::ffi::CString>,
    ) -> Bare<'n, (), JOBS, PAGE> {
        let (dir, name) = (dir.clone(), name.into());
        self.act(disk::Work::Unlink { dir, name }, [])
    }
}
