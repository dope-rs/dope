use crate::common::{echo, rig};
use dope::native;
use dope_sys::ring;
use std::{
    sync::{self, atomic},
    time,
};

const COUNT: u16 = 8;

const ASKS: [&[u8]; 3] = [b"hi", b"L1", b"L64"];

fn advance<K: ring::raw::Kernel>(drive: &mut rig::Drive<'_, '_, K, false, 16>, ms: u64) {
    use dope::timer::Span;
    let now = drive.work.ring.now();
    let rest = drive.step(now).expect("worker");
    drive
        .work
        .ring
        .enter(now, now.until(rest.min(Span::ms(ms))));
}

struct Share {
    number: usize,
    /// sockets of the port, one where the kernel steers no packet
    many: u32,
    done: sync::Arc<atomic::AtomicU32>,
    opened: sync::Arc<[atomic::AtomicU32; COUNT as usize]>,
}

impl<K: ring::raw::Kernel> rig::Case<K, false, 16> for Share {
    fn play(self, drive: &mut rig::Drive<'_, '_, K, false, 16>) {
        let begun = time::Instant::now();
        let mut rounds = 0;
        while self.done.load(atomic::Ordering::SeqCst) < self.many {
            assert!(
                begun.elapsed().as_secs() < 20,
                "{:?}",
                drive.work.host.closed
            );
            if drive.work.host.answers.len() == rounds * ASKS.len() && rounds <= 20 {
                rounds += 1;
                if rounds <= 20 {
                    for ask in ASKS {
                        drive.work.host.client.ask(ask);
                    }
                } else {
                    self.done.fetch_add(1, atomic::Ordering::SeqCst);
                }
            }
            advance(drive, 10);
        }
        assert_eq!(drive.work.host.opened[0], 1);
        assert!(
            drive.work.host.closed.is_empty(),
            "{:?}",
            drive.work.host.closed
        );
        for ask in ASKS {
            let want = echo::answer(ask);
            let got = drive.work.host.answers.iter().filter(|got| **got == want);
            assert_eq!(got.count(), 20);
        }
        self.opened[self.number].store(drive.work.host.opened[1], atomic::Ordering::SeqCst);
    }
}

#[test]
fn share() {
    use dope::datagram::Quic;
    use std::{array::from_fn, net::SocketAddr, num::NonZeroU16};
    let count = NonZeroU16::new(COUNT).expect("count");
    let quic = Quic { count, ahead: 31 };
    let here = SocketAddr::from(([127, 0, 0, 1], 0));
    let (files, address) = quic.bind(here).expect("bind");
    let many = files.len() as u32;
    let done = sync::Arc::new(atomic::AtomicU32::new(0));
    let opened = sync::Arc::new(from_fn(|_| atomic::AtomicU32::new(0)));
    let threads: Vec<_> = files
        .into_iter()
        .enumerate()
        .map(|(number, file)| {
            use dope_quic::endpoint::Worker;
            use dope_sys::socket::addr::Internet;
            use std::thread::spawn;
            let case = Share {
                number,
                many,
                done: sync::Arc::clone(&done),
                opened: sync::Arc::clone(&opened),
            };
            let run = rig::Rig {
                worker: Worker::new(number as u16, many as u16).expect("worker"),
                to: Some(Internet::from(&address)),
                port: Some((file, 10 + number as u8)),
                ..rig::Rig::new(case)
            };
            spawn(move || {
                run.mount::<native::Engine>();
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("thread");
    }
    let opened: Vec<_> = opened
        .iter()
        .map(|count| count.load(atomic::Ordering::SeqCst))
        .collect();
    assert_eq!(opened.iter().sum::<u32>(), many, "{opened:?}");
    let open = opened.iter().filter(|&&count| count > 0).count();
    assert!(open > 1 || many == 1, "{opened:?}");
}

struct Hello;

impl<K: ring::raw::Kernel> rig::Case<K, false, 16> for Hello {
    fn play(self, drive: &mut rig::Drive<'_, '_, K, false, 16>) {
        for ask in ASKS {
            drive.work.host.client.ask(ask);
        }
        let begun = time::Instant::now();
        while drive.work.host.answers.len() < ASKS.len() {
            assert!(
                begun.elapsed().as_secs() < 5,
                "{:?} {:?}",
                drive.work.host.opened,
                drive.work.host.closed
            );
            advance(drive, 100);
        }
        let mut answers = drive.work.host.answers.clone();
        answers.sort_by_key(Vec::len);
        assert_eq!(answers, ASKS.map(echo::answer));
    }
}

#[test]
fn hello() {
    let run = rig::Rig::new(Hello);
    run.mount::<native::Engine>();
}
