use crate::common;
use dope::{queue, timer, wake};
use dope_manifold::{
    desk::disk,
    keep,
    worker::{self, Kinds as _},
};
use dope_sys::{file, ring};

pub(crate) struct Test<'r, 'd, K: ring::raw::Kernel> {
    pub(crate) ring: &'r mut queue::Ring<'d, K>,
    pub(crate) host: common::Host<'d>,
    pub(super) disk: disk::Disk<'d, common::Pool, common::Host<'d>, worker::Zero>,
    pub(crate) bell: &'d wake::Bell,
}

impl<'d, K: ring::raw::Kernel> Test<'_, 'd, K> {
    pub(crate) fn user(&mut self, at: u32) -> common::User<'d> {
        fn make<'d, H, W: keep::Keep<'d, H>>(host: &mut H) -> W {
            W::make(host, &mut Default::default())
        }
        common::User {
            wait: make(&mut self.host),
            wake: self.bell.wake(at),
        }
    }

    /// asks, and returns the address of the note
    pub(crate) fn ask(
        &mut self,
        user: &mut common::User<'d>,
        work: disk::Work,
        note: &[u8],
    ) -> *const u8 {
        use dope_manifold::desk::Look;
        let idle = match user.wait.look(&self.host.desk) {
            Look::Idle(idle) => Some(idle),
            _ => None,
        }
        .expect("idle");
        let mut sheet = idle.note(&mut self.host.desk);
        let mut space = sheet.space();
        let at = space.lend().rest().as_ptr();
        assert!(space.put(note).is_ok());
        sheet.ask(user.wake, work);
        at
    }

    pub(crate) fn call(&mut self) {
        self.disk
            .call(common::NOW, &mut self.host, self.ring, self.bell);
    }

    fn rest(&mut self) -> timer::Due {
        self.disk.rest(common::NOW, &mut self.host)
    }

    pub(crate) fn land(&mut self) {
        let mut tries = 0..10;
        loop {
            use dope::timer::Span;
            tries.next().expect("completion");
            let now = self.ring.now();
            self.ring.enter(now, now.until(Span::ms(1000)));
            let mut batch = self.ring.batch().most(1);
            let run = self
                .disk
                .land(&mut batch, common::NOW, &mut self.host, self.bell);
            if run == worker::Run::Some {
                return;
            }
        }
    }

    /// one turn that waits for nothing
    pub(crate) fn turn(&mut self) -> worker::Run {
        self.call();
        self.ring.enter(common::NOW, timer::Due::PAST);
        let mut batch = self.ring.batch().most(1);
        self.disk
            .land(&mut batch, common::NOW, &mut self.host, self.bell)
    }

    /// asks for what the kernel does in `steps`
    pub(crate) fn steps(&mut self, user: &mut common::User<'d>, work: disk::Work, steps: u8) {
        self.ask(user, work, &[]);
        self.call();
        for _ in 0..steps {
            self.land();
        }
    }

    pub(crate) fn send(&mut self, user: &mut common::User<'d>, work: disk::Work, note: &[u8]) {
        self.ask(user, work, note);
        assert_eq!(self.rest(), timer::Due::PAST);
        self.call();
        assert_eq!(self.rest(), timer::Due::NONE);
        self.land();
    }

    pub(crate) fn settle(&mut self, wait: &mut impl keep::Keep<'d, common::Host<'d>>) {
        use dope::wake::At;
        use dope_manifold::{conn::Ranks, io::Pass};
        let pass = Pass {
            now: common::NOW,
            bell: self.bell,
            bells: At::FIRST.rows(0),
            purse: Ranks::NONE,
        };
        wait.settle(&mut self.host, &(&pass).into());
    }

    pub(crate) fn quit(&mut self, wait: &mut impl keep::Keep<'d, common::Host<'d>>) {
        wait.quit(&mut self.host);
    }

    pub(crate) fn done(&mut self, user: &mut common::User<'d>) {
        use dope_manifold::desk::disk::Reply;
        let answer = user.done(&self.host.desk).0;
        assert!(matches!(answer, Ok(Reply::Done)));
        self.quit(&mut user.wait);
    }

    /// the error of the kernel
    pub(crate) fn fault(&mut self, user: &mut common::User<'d>) -> file::Open {
        use crate::common::Fault;
        let why = match user.done(&self.host.desk).0 {
            Err(Fault::File(why)) => Some(*why),
            _ => None,
        }
        .expect("expected a file fault");
        self.quit(&mut user.wait);
        why
    }
}
