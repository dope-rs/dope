use dope::{file, queue};
use o3::proof::region;
use std::{fs, mem, os::unix::net};

pub mod common;

struct Run {
    file: fs::File,
    own: net::UnixStream,
}

impl queue::Start for Run {
    type Store = queue::Room;
    type Bed<'d> = [mem::MaybeUninit<file::Job<Vec<u8>>>; 1];
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        jobs: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use common::NOW;
        use dope::{
            file::Write,
            queue::{Half, One, Tag},
            timer::Due,
        };
        use std::{os::fd::AsFd as _, rc::Rc};
        let files = ring.files(2).expect("files");
        ring.install(files.at(1), self.own.as_fd()).expect("own");
        common::Setup::slots::<One>(ring).close(files.at(0));
        let field = ring.lease::<Tag<0>>().expect("pages");
        let (_, mut pages) = room.lane(field);
        let page = pages.next().expect("page");
        let _ = Half::cut(page)
            .1
            .submit(common::Setup::slots::<One>(ring), files.at(1));
        let mut job = file::Job::new(b"kept".to_vec());
        job.file = Some(Rc::new(self.file.into()));
        let field = ring.lease::<Tag<1>>().expect("jobs");
        let (_, mut jobs) = field.lane(jobs, [job].into_iter());
        let job = jobs.next().expect("job");
        let _ = job.submit::<Write, _>(common::Setup::slots::<One>(ring), ());
        ring.enter(NOW, Due::PAST);
    }
}

#[test]
fn unread() {
    use std::{
        fs::remove_file,
        io::{Read as _, Seek as _, SeekFrom},
    };
    let plan = common::Setup::plan::<4, 8, 3>();
    let dir = common::Setup::dir("end");
    let path = dir.join("kept");
    let mut kept = fs::File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&path)
        .expect("file");
    remove_file(path).expect("remove");
    let (own, mut peer) = net::UnixStream::pair().expect("pair");
    let mut room = common::Setup::room::<1, 1>();
    let file = kept.try_clone().expect("clone");
    <queue::Ring>::mount(&plan, &mut room, Run { file, own }).expect("mount");
    assert_eq!(peer.read(&mut [0]).expect("the end"), 0);
    let mut text = String::new();
    kept.seek(SeekFrom::Start(0)).expect("seek");
    kept.read_to_string(&mut text).expect("text");
    assert!(["", "kept"].contains(&text.as_str()), "{text}");
}
