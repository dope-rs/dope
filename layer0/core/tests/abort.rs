use dope::{file, queue};
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;
use std::{io, mem};

pub mod common;
pub mod sealed;

struct Run(String, Option<play::Net>);

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = queue::Room;
    type Bed<'d> = [mem::MaybeUninit<file::Job<[u8; 1]>>; 1];
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        jobs: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use common::{End, NOW};
        use dope::{
            queue::{Half, One, Poll, Tag},
            timer::Due,
        };
        use dope_test::play::What;

        let files = ring.files(1).expect("files");
        let case = self.0.as_str();
        let slot = files.at(u32::from(case == "place"));
        let field = ring.lease::<Tag<0>>().expect("field");
        let (lane, mut rows) = room.lane(field);
        match case {
            "close" => {
                use dope::queue::Two;
                use std::os::fd::AsFd;
                let (read, _write) = io::pipe().expect("pipe");
                ring.install(slot, read.as_fd()).expect("reader");
                let (_, rest) = common::Setup::slots::<Two>(ring).ask::<Poll, Tag<0>>(slot, 0);
                rest.close(slot);
                return ring.enter(NOW, Due::PAST);
            }
            "empty" => {
                common::Setup::slots::<One>(ring).close(slot);
                ring.enter(NOW, Due::PAST);
                let _ = End::wait(ring).front().expect("failed close").stray();
                return;
            }
            "file" | "name" => {
                use dope::file::Link;
                let field = ring.lease::<Tag<1>>().expect("jobs");
                let mut job = file::Job::new([0]);
                if case == "file" {
                    use dope::file::path::Relative;
                    job.names[0] = Some(Relative::parse(b"name").expect("path").into());
                }
                let (_, mut jobs) = field.lane(jobs, [job].into_iter());
                let job = jobs.next().expect("job");
                let _ = job.submit::<Link, _>(common::Setup::slots::<One>(ring), ());
                return;
            }
            "field" | "kind" => {
                let _ = common::Setup::slots::<One>(ring).ask::<Poll, Tag<0>>(slot, 0);
            }
            "none" => {}
            "recv" | "send" => {
                let mut page = rows.next().expect("page");
                let slots = common::Setup::slots::<One>(ring);
                if case == "send" {
                    page.push(&[1; 10]).expect("bytes");
                    let _ = Half::cut(page).0.submit(slots, slot);
                } else {
                    let _ = Half::cut(page).1.submit(slots, slot);
                }
            }
            _ => panic!("{case}"),
        }
        ring.enter(NOW, Due::PAST);
        let net = self.1.as_ref().expect("played kernel");
        match case {
            "recv" => net.at(1).answer(What::Recv, 12, 0),
            "send" => net.at(1).answer(What::Send, 12, 0),
            "field" => net.stray(0x106 << 48),
            "kind" => net.stray(0x1a << 48),
            _ => net.stray(0x1b << 48),
        }
        let mut batch = End::wait(ring);
        let event = batch.front().expect("event");
        match case {
            "send" => {
                let done = event.once::<Tag<0>, queue::Send>();
                let _ = Half::land(&lane, done.ok().expect("send completion").0);
            }
            "recv" => {
                use dope::queue::Recv;
                let done = event.once::<Tag<0>, Recv>();
                let _ = Half::land(&lane, done.ok().expect("receive completion").0);
            }
            _ => {
                if let Err(event) = event.once::<Tag<0>, Poll>() {
                    let _ = event.stray();
                }
            }
        }
    }
}

#[test]
#[ignore = "child"]
fn child() {
    use std::io::stdin;
    let case = stdin().lines().next().expect("case").expect("line");
    let plan = common::Setup::plan::<2, 2, 2>();
    let mut room = common::Setup::room::<1, 10>();
    if let "close" | "empty" = case.as_str() {
        use sealed::Engine;
        queue::Ring::<Engine>::mount(&plan, &mut room, Run(case, None))
    } else {
        use dope_test::play::Engine;
        let run = Run(case, Some(play::Net::new()));
        queue::Ring::<Engine>::mount(&plan, &mut room, run)
    }
    .expect("mount");
}

#[test]
fn abort() {
    use std::io::Write;
    let stray = |tag| format!("stray Return {{ word: {tag:x}000000000000, value: 0, flags: 0 }}");
    for (case, cause) in [
        ("none", stray(0x1b).as_str()),
        ("field", &stray(0x106)),
        ("kind", &stray(0x1a)),
        ("recv", "page 12 of 10"),
        ("send", "page 12 of 10"),
        ("close", "file closed under 1 entries"),
        (
            "empty",
            "stray Return { word: ff7fffffffffffff, value: fffffff7, flags: 0 }",
        ),
        ("place", "file place 1 of 1"),
        ("file", "job without its file"),
        ("name", "job without its name"),
    ] {
        let (read, mut write) = io::pipe().expect("pipe");
        write.write_all(case.as_bytes()).expect("case");
        drop(write);
        use dope_test::Child;
        Child::new("child").stdin(read).dies(cause);
    }
}
