use dope::queue;
use dope_sys::ring;
use o3::proof::region;
use std::mem;

pub mod common;
pub mod sealed;

const PLAN: ring::Plan = common::Setup::plan::<4, 8, 3>();

struct Run {
    job: dope::file::Job<Vec<u8>>,
    long: bool,
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = queue::Room;
    type Bed<'d> = (
        [mem::MaybeUninit<dope::file::Job<Vec<u8>>>; 1],
        [mem::MaybeUninit<dope::file::Job<queue::Loan<'d, queue::Tag<1>, queue::Page<'d>>>>; 1],
    );
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        (jobs, read): &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use common::{End, NOW};
        use dope::{
            file::{Append, Write},
            queue::{One, Poll},
            timer::{Due, Span},
        };
        use std::{
            io::{self, pipe},
            os::fd::AsFd,
        };

        let (lane, mut rows) = ring
            .lease::<queue::Tag<0>>()
            .expect("jobs")
            .lane(jobs, [self.job].into_iter());
        let row = rows.next().expect("job");
        let (sent, _) = row.submit::<Write, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, count, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        if self.long {
            assert_eq!(count, Ok(2_147_479_552));
            *row = dope::file::Job::new(Vec::new());
            return;
        }
        assert_eq!(count, Ok(5));
        let (sent, _) = row.submit::<dope::file::Sync, _>(
            common::Setup::slots::<One>(ring),
            dope_sys::file::Sync::All,
        );
        let (mut row, result, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        assert_eq!(result, Ok(()));

        let field = ring.lease::<queue::Tag<1>>().expect("pages");
        let (_, mut loans) = room.lane(field);
        let mut job = dope::file::Job::new(loans.next().expect("page"));
        job.file.clone_from(&row.file);
        job.memory.restart(2);
        job.offset = 1;
        let (input, mut reads) = ring
            .lease::<queue::Tag<2>>()
            .expect("reads")
            .lane(read, [job].into_iter());
        let read = reads.next().expect("read");
        let (sent, _) =
            read.submit::<dope::file::Read, _>(common::Setup::slots::<One>(ring), u32::MAX);
        let (mut read, count, _) = input.settle(End::done(sent, End::wait(ring).once()));
        assert_eq!(count, Ok(4));
        read.memory.space().land(count.expect("bytes") as usize);
        assert_eq!(read.memory.rest(), b"hole");

        row.memory = (0..=255).collect();
        row.done = 200;
        row.offset = 100;
        let (sent, _) = row.submit::<Write, _>(common::Setup::slots::<One>(ring), ());
        let (mut row, count, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        assert_eq!(count, Ok(56));
        read.memory.restart(0);
        read.offset = 300;
        let (sent, _) = read.submit::<dope::file::Read, _>(common::Setup::slots::<One>(ring), 56);
        let (mut read, count, _) = input.settle(End::done(sent, End::wait(ring).once()));
        read.memory.space().land(count.expect("rest") as usize);
        assert_eq!(read.memory.rest(), &row.memory[200..]);
        read.file = None;

        let files = ring.files(2).expect("pipe");
        let (source, sink) = (files.at(0), files.at(1));
        let (mut rx, tx) = pipe().expect("pipe");
        ring.install(source, rx.as_fd()).expect("reader");
        ring.install(sink, tx.as_fd()).expect("writer");
        *row = dope::file::Job::new(b"line".to_vec());
        let _ = common::Setup::slots::<One>(ring).ask::<Poll, queue::Tag<3>>(source, 3);
        ring.enter(NOW, Due::PAST);
        let (sent, _) = row.submit::<Append, _>(common::Setup::slots::<One>(ring), sink);
        let early = End::wait(ring)
            .once::<queue::Tag<3>, Poll>()
            .map(|(ready, _)| ready.read().0);
        let (mut row, count, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        let ready = match early {
            Some(note) => note,
            None => {
                End::land(End::wait(ring).once::<queue::Tag<3>, Poll>())
                    .read()
                    .0
            }
        };
        assert_eq!((ready, count), (3, Ok(4)));
        let mut line = [0; 4];
        io::Read::read_exact(&mut rx, &mut line).expect("line");
        assert_eq!(&line, b"line");

        row.memory = vec![7; 300_000];
        let (sent, _) = row.submit::<Append, _>(common::Setup::slots::<One>(ring), sink);
        let (mut row, count, _) = lane.settle(End::done(sent, End::wait(ring).once()));
        let count = count.expect("short write") as usize;
        assert!((1..row.memory.len()).contains(&count));
        let mut bytes = vec![0; count];
        io::Read::read_exact(&mut rx, &mut bytes).expect("partial");
        assert_eq!(bytes, row.memory[..count]);
        row.memory = Vec::new();

        let start = ring.now();
        ring.enter(start, start.until(Span::ms(20)));
        assert!((19..=200).contains(&ring.now().since(start).get()));
    }
}

fn check<K: ring::raw::Kernel>() {
    use std::{
        fs::{self, remove_file},
        rc::Rc,
    };
    let dir = common::Setup::dir("files");
    let path = dir.join("whole");
    let file = fs::File::create_new(&path).expect("new");
    remove_file(path).expect("unlink");
    let mut job = dope::file::Job::new(b"whole".to_vec());
    job.file = Some(Rc::new(dope::file::File::from(file)));
    let mut room = common::Setup::room::<1, 64>();
    queue::Ring::<K>::mount(&PLAN, &mut room, Run { job, long: false }).expect("ring");

    let file = fs::File::create("/dev/null").expect("null");
    let mut job = dope::file::Job::new(vec![0; (5 << 30) + 1]);
    job.file = Some(Rc::new(dope::file::File::from(file)));
    queue::Ring::<K>::mount(&PLAN, &mut room, Run { job, long: true }).expect("ring");
}

#[test]
fn native() {
    check::<native::Engine>();
}

#[test]
fn posix() {
    use sealed::Engine;
    check::<Engine>();
}

#[test]
fn polled() {
    check::<native::Polled<native::Look>>();
    check::<native::Polled<native::Sleep>>();
}
