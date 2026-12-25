use dope::queue;
use dope_sys::ring;
use o3::proof::region;
use std::{mem, path};

pub mod common;
pub mod sealed;

struct Names<'a>(&'a path::Path);

fn own(name: &str) -> std::ffi::CString {
    use dope::file::path::Relative;
    Relative::parse(name.as_bytes()).expect("path").into()
}

impl<K: ring::raw::Kernel> queue::Start<K> for Names<'_> {
    type Store = queue::Room;
    type Bed<'d>
        = [mem::MaybeUninit<dope::file::Job<queue::Loan<'d, queue::Tag<0>, queue::Page<'d>>>>; 1]
    where
        Self: 'd;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        room: &'d mut queue::Room,
        jobs: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use crate::common::End;
        use dope::{
            file::{How, Link, Look, Read, Unlink, With, Write},
            queue::One,
        };
        use dope_sys::{
            file::{Facts, Kind, Lookup},
            ring::raw::Stat,
        };
        use std::{
            fs::{File, metadata, remove_dir, remove_file, write},
            os::unix::fs::{PermissionsExt as _, symlink},
            rc::Rc,
        };

        let field = ring.lease::<queue::Tag<0>>().expect("pages");
        let (_, mut loans) = room.lane(field);
        let mut job = dope::file::Job::new(loans.next().expect("page"));
        let dir = File::open(self.0).expect("directory");
        job.dir = Some(Rc::new(dir.into()));
        let (lane, mut rows) = ring
            .lease::<queue::Tag<1>>()
            .expect("jobs")
            .lane(jobs, [job].into_iter());
        let mut row = rows.next().expect("job");
        for (step, name) in ["d", "d", "x/d"].into_iter().enumerate() {
            use dope::file::Folder;
            row.names[0] = Some(own(name));
            let (sent, _) = row.submit::<Folder, _>(common::Setup::slots::<One>(ring), 0o700);
            let result;
            (row, result, _) = lane.settle(End::done(sent, End::wait(ring).once()));
            assert!(matches!(
                (step, result),
                (0, Ok(()))
                    | (1, Err(dope_sys::file::Open::Exists(_)))
                    | (2, Err(dope_sys::file::Open::Missing(_)))
            ));
        }
        let path = self.0.join("d");
        let mode = metadata(&path).expect("folder").permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
        remove_dir(path).expect("empty");
        row.with = With::How(How::stage(0o600));
        row.names[0] = None;
        let (sent, _) = row.submit::<dope::file::Open, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, stage, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        row.file = Some(Rc::new(stage.expect("open")));
        row.memory.push(b"hello").expect("data");
        let (sent, _) = row.submit::<Write, _>(common::Setup::slots::<One>(ring), ());
        let (row, count, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        assert_eq!(count, Ok(5));
        let (sent, _) = row.submit::<dope::file::Sync, _>(
            common::Setup::slots::<One>(ring),
            dope_sys::file::Sync::All,
        );
        let (mut row, sync, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        sync.expect("sync");

        row.names[0] = Some(own("a"));
        let (sent, _) = row.submit::<Link, _>(common::Setup::slots::<One>(ring), ());
        let (row, link, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        link.expect("link");
        let (sent, _) = row.submit::<Link, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, link, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        assert!(matches!(link, Err(dope_sys::file::Open::Exists(_))));
        write(self.0.join("b"), b"kept").expect("taken");
        row.names[1] = Some(own("b"));
        row.file = row.dir.clone();
        for kind in [dope_sys::file::Rename::New, dope_sys::file::Rename::Replace] {
            let (sent, _) =
                row.submit::<dope::file::Rename, _>(common::Setup::slots::<One>(ring), kind);
            let rename;
            (row, rename, _) = lane.settle(End::done(sent, End::wait(ring).once()));
            if kind == dope_sys::file::Rename::New {
                use std::fs::read;
                assert!(matches!(rename, Err(dope_sys::file::Open::Exists(_))));
                assert_eq!(read(self.0.join("b")).expect("kept"), b"kept");
            } else {
                rename.expect("rename");
            }
        }
        row.file = None;

        let link = self.0.join("c");
        symlink("b", &link).expect("symlink");
        row.names[0] = Some(own("c"));
        row.with = With::Facts(Stat::BLANK);
        let (sent, _) = row.submit::<Look, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, look, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        look.expect("facts of the link itself");
        let With::Facts(facts) = &row.with else {
            panic!("no facts")
        };
        assert_eq!(Facts::from(facts).kind, Kind::Link);
        row.with = With::How(How::READ.beneath());
        let (sent, _) = row.submit::<dope::file::Open, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, open, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        assert!(
            matches!(open, Err(dope_sys::file::Open::Loop(_))),
            "open beneath must reject the symlink with ELOOP"
        );
        remove_file(link).expect("remove link");

        row.names[0] = Some(own("b"));
        let (sent, _) = row.submit::<dope::file::Open, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, file, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        row.file = Some(Rc::new(file.expect("readable")));
        row.memory.restart(0);
        let (sent, _) = row.submit::<Read, _>(common::Setup::slots::<One>(ring), u32::MAX);
        let (mut row, count, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        row.memory.space().land(count.expect("read") as usize);
        assert_eq!(row.memory.rest(), b"hello");
        let (sent, _) = row.submit::<Unlink, _>(common::Setup::slots::<One>(ring), ());
        let (row, unlink, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        unlink.expect("unlink");
        let (sent, _) = row.submit::<Unlink, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, unlink, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        assert!(matches!(unlink, Err(Lookup::Missing(_))));

        row.with = With::How(How::stage(0o600));
        row.names[0] = None;
        let (sent, _) = row.submit::<dope::file::Open, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, stage, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        row.dir = None;
        drop(stage.expect("unused"));
    }
}

fn check<K: ring::raw::Kernel>() {
    let plan = common::Setup::plan::<4, 8, 1>();
    let dir = common::Setup::dir("names");
    let mut room = common::Setup::room::<1, 5>();
    queue::Ring::<K>::mount(&plan, &mut room, Names(&dir)).expect("mount file ring");
    use std::fs::read_dir;
    assert!(read_dir(&dir).expect("list directory").next().is_none());
}

#[test]
fn native() {
    check::<native::Engine>();
}

#[test]
fn posix() {
    use crate::sealed::Engine;
    check::<Engine>();
}

#[test]
fn polled() {
    check::<native::Polled<native::Look>>();
    check::<native::Polled<native::Sleep>>();
}
