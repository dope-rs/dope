use crate::{
    file::{self, pipe},
    resource,
};
use dope::queue;
use dope_manifold::{conn, desk::disk, worker};
use dope_sys::ring;
use std::{io, num, path, pin, rc, task};

/// for who only reads, so that a pipe without a writer holds nobody up
const READ: dope::file::How = {
    use dope_sys::file::NONBLOCK;
    dope::file::How::new(dope_sys::file::READ | NONBLOCK, 0)
};

/// the files below one folder; a name never leads out of it, and no link is followed
///
/// ```
/// use dope_fiber::file::{Dir, Fault};
///
/// #[dope_fiber::fiber]
/// async fn count(home: Dir) -> Result<u64, Fault> {
///     let text = home.read("count", 32).await?;
///     let count = String::from_utf8_lossy(&text).parse().unwrap_or(0) + 1;
///     home.write("count", format!("{count}")).await?;
///     Ok(count)
/// }
/// ```
#[derive(Clone)]
pub struct Dir {
    pub disk: crate::file::Disk,
    /// the folder that stands open
    pub own: rc::Rc<dope::file::File>,
}

/// others have their turn before this fiber goes on
#[derive(Default)]
struct Others(bool);

impl crate::Op for Others {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<()> {
        use std::mem::replace;
        if replace(&mut self.get_mut().0, true) {
            return task::Poll::Ready(());
        }
        turn.wake().wake();
        task::Poll::Pending
    }
}

impl Dir {
    /// all of a file, `most` bytes at most: a longer one is [`Fault::Long`](file::Fault::Long)
    #[dope_gen::fiber(crate = crate)]
    pub async fn read(
        &self,
        name: impl crate::file::Name,
        most: usize,
    ) -> Result<Vec<u8>, file::Fault> {
        let file = self.open(name).await?;
        let size = file.facts()?.size;
        if size > most as u64 {
            return Err(file::Fault::Long);
        }
        let mut all = Vec::with_capacity(size as usize);
        loop {
            let page = file.read(all.len() as u64, u32::MAX).await?;
            if page.len() > most - all.len() {
                return Err(file::Fault::Long);
            }
            all.extend_from_slice(page);
            if page.is_empty() || all.len() as u64 == size {
                return Ok(all);
            }
        }
    }

    /// the old file is there or the new one, whenever the system stops; a worker without a ring waits for the disk
    #[dope_gen::fiber(crate = crate)]
    pub async fn write(
        &self,
        name: impl crate::file::Name,
        bytes: impl AsRef<[u8]>,
    ) -> Result<(), file::Fault> {
        let place = crate::file::place::Place::find(self, name).await?;
        let mut stage = place.stage(dope_sys::file::Rename::Replace).await?;
        stage.fill(bytes.as_ref()).await?;
        stage.publish().await
    }

    /// the same for a free name, else `Open::Exists`; a new file is its owner's alone, a replaced one keeps its mode
    #[dope_gen::fiber(crate = crate)]
    pub async fn create(
        &self,
        name: impl crate::file::Name,
        bytes: impl AsRef<[u8]>,
    ) -> Result<(), file::Fault> {
        let place = crate::file::place::Place::find(self, name).await?;
        let mut stage = place.stage(dope_sys::file::Rename::New).await?;
        stage.fill(bytes.as_ref()).await?;
        stage.publish().await
    }

    /// `write` in pieces: finished it is whole under its name, dropped it was never there
    #[dope_gen::fiber(crate = crate)]
    pub async fn stage(&self, name: impl crate::file::Name) -> Result<pipe::Out, file::Fault> {
        let place = crate::file::place::Place::find(self, name).await?;
        Ok(place.stage(dope_sys::file::Rename::Replace).await?.into())
    }

    /// `create` in pieces: `finish` says `Open::Exists` to whoever was not the first
    #[dope_gen::fiber(crate = crate)]
    pub async fn fresh(&self, name: impl crate::file::Name) -> Result<pipe::Out, file::Fault> {
        let place = crate::file::place::Place::find(self, name).await?;
        Ok(place.stage(dope_sys::file::Rename::New).await?.into())
    }

    /// the end of a file that grows, made if it is not there
    #[dope_gen::fiber(crate = crate)]
    pub async fn append(
        &self,
        name: impl crate::file::Name,
    ) -> Result<crate::file::Tail, file::Fault> {
        use crate::file::Goes;
        use dope_sys::file::{APPEND, WRITE};
        let place = crate::file::place::Place::find(self, name).await?;
        let file = place.open(WRITE | APPEND).await?;
        let goes = Goes::new(file.disk, file.own.clone(), None);
        Ok(crate::file::Tail::new(
            goes,
            crate::file::firm::Firm::new(file, place.home),
        ))
    }

    /// a file that is changed in its place, made if it is not there
    #[dope_gen::fiber(crate = crate)]
    pub async fn edit(
        &self,
        name: impl crate::file::Name,
    ) -> Result<crate::file::Edit, file::Fault> {
        use dope_sys::file::RDWR;
        let place = crate::file::place::Place::find(self, name).await?;
        let file = place.open(RDWR).await?;
        let firm = crate::file::firm::Firm::new(file.clone(), place.home);
        Ok(crate::file::Edit::new(file, firm))
    }

    /// a file from its start to its end
    #[dope_gen::fiber(crate = crate)]
    pub async fn come(&self, name: impl crate::file::Name) -> Result<pipe::Come, file::Fault> {
        Ok(self.open(name).await?.come(0..u64::MAX))
    }

    #[dope_gen::fiber(crate = crate)]
    pub async fn open(
        &self,
        name: impl crate::file::Name,
    ) -> Result<crate::file::File, file::Fault> {
        let Self { disk, own } = self;
        let own = disk.open(own, name.name()?, READ.beneath()).await?;
        Ok(crate::file::File { disk: *disk, own })
    }

    /// the same where links are followed that stay within the folder
    #[dope_gen::fiber(crate = crate)]
    pub async fn follow(
        &self,
        name: impl crate::file::Name,
    ) -> Result<crate::file::File, file::Fault> {
        let Self { disk, own } = self;
        let own = disk.open(own, name.name()?, READ.within()).await?;
        Ok(crate::file::File { disk: *disk, own })
    }

    /// what the system knows of a name, of a link its own
    #[dope_gen::fiber(crate = crate)]
    pub async fn facts(
        &self,
        name: impl crate::file::Name,
    ) -> Result<dope_sys::file::Facts, file::Fault> {
        crate::file::place::Place::find(self, name)
            .await?
            .facts()
            .await
    }

    /// what lies in this folder, `most` names at most; the worker reads them itself, 256 a turn
    #[dope_gen::fiber(crate = crate)]
    pub async fn list(&self, most: usize) -> Result<Vec<crate::file::Entry>, file::Fault> {
        use dope_sys::file::Names;
        use std::os::fd::AsFd as _;
        let mut all = Vec::new();
        for row in Names::open(self.own.as_fd())? {
            if all.len() == most {
                return Err(file::Fault::Long);
            }
            let (name, kind) = row?;
            all.push(crate::file::Entry { name, kind });
            if all.len() % 256 == 0 {
                Others::default().await;
            }
        }
        Ok(all)
    }

    /// a new folder, its owner's alone
    #[dope_gen::fiber(crate = crate)]
    pub async fn make(&self, name: impl crate::file::Name) -> Result<(), file::Fault> {
        let crate::file::place::Place { home, name, .. } =
            crate::file::place::Place::find(self, name).await?;
        let work = disk::Work::Folder {
            dir: home,
            name,
            mode: 0o700,
        };
        self.disk.act(work).await
    }

    /// takes the place of what lies under the second name; a crash right behind it may undo it
    #[dope_gen::fiber(crate = crate)]
    pub async fn rename(
        &self,
        from: impl crate::file::Name,
        to: impl crate::file::Name,
    ) -> Result<(), file::Fault> {
        let from = crate::file::place::Place::find(self, from).await?;
        let to = crate::file::place::Place::find(self, to).await?;
        let work = disk::Work::Rename {
            dirs: [from.home, to.home],
            names: [from.name, to.name],
            kind: dope_sys::file::Rename::Replace,
        };
        self.disk.act(work).await
    }

    /// a file or a link goes; a crash right behind it may bring it back
    #[dope_gen::fiber(crate = crate)]
    pub async fn remove(&self, name: impl crate::file::Name) -> Result<(), file::Fault> {
        let crate::file::place::Place { home, name, .. } =
            crate::file::place::Place::find(self, name).await?;
        self.disk.act(disk::Work::Unlink { dir: home, name }).await
    }

    /// a folder below this one, by the same disk
    #[dope_gen::fiber(crate = crate)]
    pub async fn within(&self, name: impl crate::file::Name) -> Result<Self, file::Fault> {
        let Self { disk, own } = self;
        let own = disk
            .open(own, name.name()?, dope::file::How::DIR.beneath())
            .await?;
        Ok(Self { disk: *disk, own })
    }
}

impl resource::Resource for Dir {
    type Config<'a> = &'a path::Path;
    type Error = io::Error;
    type Store = <crate::file::Disk as resource::Resource>::Store;
    type Bed<'d> = <crate::file::Disk as resource::Resource>::Bed<'d>;
    type Part<'d> = <crate::file::Disk as resource::Resource>::Part<'d>;
    type Door<'d, I> = <crate::file::Disk as resource::Resource>::Door<'d, I>;
    type Asks<'d, I, const J: usize> = <crate::file::Disk as resource::Resource>::Asks<'d, I, J>;

    fn disk(&self) -> Option<crate::file::Disk> {
        Some(self.disk)
    }

    fn rows(_: &path::Path, workers: num::NonZeroUsize) -> Result<u32, resource::Few> {
        crate::file::Disk::rows((), workers)
    }

    fn open<'d, P, I>(
        root: &path::Path,
        site: resource::Site<'_, 'd, P>,
        store: &'d mut Self::Store,
        bed: &'d mut Self::Bed<'d>,
    ) -> io::Result<resource::Opened<'d, Self, I>> {
        use dope_sys::file::DIR;
        use std::{fs::File, os::unix::fs::OpenOptionsExt as _};
        let own = File::options().read(true).custom_flags(DIR).open(root);
        let own = own.map_err(|cause| {
            let text = format!("Cannot open {} ({cause}).", root.display());
            io::Error::new(cause.kind(), text)
        })?;
        let resource::Opened { handle, part, door } =
            <crate::file::Disk as resource::Resource>::open::<P, I>((), site, store, bed)?;
        let own = rc::Rc::new(own.into());
        Ok(resource::Opened {
            handle: Self { disk: handle, own },
            part,
            door,
        })
    }
}

impl<'d, N, H, I> resource::Mount<'d, N, H, I> for Dir
where
    N: worker::Nat,
    crate::file::Disk: resource::Mount<'d, N, H, I>,
{
    type Place = <crate::file::Disk as resource::Mount<'d, N, H, I>>::Place;
    type Kinds = <crate::file::Disk as resource::Mount<'d, N, H, I>>::Kinds;

    fn mount<K: ring::raw::Kernel>(
        door: Self::Door<'d, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        <crate::file::Disk as resource::Mount<'d, N, H, I>>::mount(door, place, ring, host)
    }
}
