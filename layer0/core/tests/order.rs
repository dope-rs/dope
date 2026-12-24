use dope::queue;
use dope_sys::ring;
use o3::proof::region;
use std::{io::Write as _, mem, net, os::fd::AsFd as _};

pub mod common;
pub mod sealed;

enum Say {}
enum Hear {}

const TX: usize = 64;
const RX: usize = 4;
const PLAN: ring::Plan = common::Setup::plan::<16, 32, 4>();

impl queue::Field for Say {
    const ID: u8 = 1;
}

impl queue::Size for Say {
    const SIZE: usize = TX;
}

impl queue::Field for Hear {
    const ID: u8 = 2;
}

impl queue::Size for Hear {
    const SIZE: usize = RX;
}

/// where the receive stands relative to a send that does not wait
#[derive(Clone, Copy, Debug)]
enum Place {
    Behind(queue::Next),
    Front(queue::Next),
    /// submitted earlier
    Before(queue::Next),
    /// submitted earlier, with the send flushed in the middle of a pass
    Amid(queue::Next),
}

/// one completion
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Word {
    /// the send took nothing
    Short,
    Came,
}

struct Run(bool);

struct Desk<'r, 'd, K: ring::raw::Kernel> {
    ring: &'r mut queue::Ring<'d, K>,
    wave: queue::Wave<'d, Say, &'static [u8]>,
    basin: queue::Basin<'d, Hear, 8>,
    slot: queue::Slot<'d>,
    peer: net::TcpStream,
}

impl<K: ring::raw::Kernel> Desk<'_, '_, K> {
    fn say(&mut self) {
        let slots = common::Setup::slots::<queue::One>(self.ring);
        let mut berth = self.wave.berth().expect("berth");
        berth.space().cut(TX).expect("room").fill(b'.');
        let _ = berth.send(1, slots, self.slot);
    }

    fn hear(&mut self, next: queue::Next) {
        let slots = common::Setup::slots::<queue::One>(self.ring);
        let most = 3 * RX as u32;
        let _ = self.basin.pick(slots, self.slot, 2, next, most);
    }

    fn enter(&mut self) -> Vec<Word> {
        use crate::common::NOW;
        use dope::timer::Due;
        self.ring.enter(NOW, Due::PAST);
        self.read()
    }

    /// flushes the queue in the middle of a pass
    fn hand(&mut self) -> Vec<Word> {
        let _ = self.ring.batch::<queue::Zero>().hand();
        self.read()
    }

    fn read(&mut self) -> Vec<Word> {
        let mut words = Vec::new();
        let mut batch = self.ring.batch::<queue::Zero>();
        self.wave.handed(&batch.handed().expect("an empty queue"));
        while let Some(event) = batch.front() {
            use dope::queue::Now;
            words.push(match event.once::<Say, Now>() {
                Ok((receipt, _)) => {
                    let (_, short, _) = self.wave.land(receipt);
                    if short.is_ok_and(|short| short.sent == TX as u32) {
                        continue;
                    }
                    Word::Short
                }
                Err(event) => {
                    use dope::queue::{Pick, Picked};
                    let receipt = event.once::<Hear, Pick>().ok().expect("a receive").0;
                    let (2, Picked::Came(came), _) = self.basin.land(receipt) else {
                        panic!("no bytes")
                    };
                    self.basin.give(came.window);
                    Word::Came
                }
            });
        }
        self.basin.publish(8);
        words
    }

    /// the completions, in order, of a receive of three windows and a send without room
    fn ask(&mut self, place: Place) -> Vec<Word> {
        if let Place::Before(next) | Place::Amid(next) = place {
            self.hear(next);
            assert_eq!(self.enter(), []);
        }
        self.peer.write_all(&[7; 3 * RX]).expect("three windows");
        let mut words = Vec::new();
        match place {
            Place::Behind(next) => {
                self.say();
                self.hear(next);
            }
            Place::Front(next) => {
                self.hear(next);
                self.say();
            }
            Place::Before(_) => self.say(),
            Place::Amid(_) => {
                self.say();
                let told = self.hand();
                assert_eq!(
                    told,
                    [Word::Short],
                    "what stands is told where a pass begins"
                );
                words = told;
            }
        }
        words.extend(self.enter());
        for _ in 0..100 {
            if words.iter().filter(|word| **word == Word::Came).count() == 3 {
                break;
            }
            words.extend(self.enter());
        }
        words
    }
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = [queue::Room; 2];
    type Bed<'d> = [mem::MaybeUninit<queue::Load<&'static [u8]>>; 1];
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        [answers, windows]: &'d mut Self::Store,
        loads: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use crate::common::End;
        let door = common::Setup::door();
        let (server, peer) = door.pair();
        let slot = ring.files(1).expect("file").at(0);
        ring.install(slot, server.as_fd()).expect("install");
        let field = ring.lease().expect("answers");
        let wave = queue::Wave::new(field, answers.bytes(), loads);
        let field = ring.lease().expect("windows");
        let mut basin = queue::Basin::open(field, windows.bytes(), ring).expect("windows");
        basin.publish(8);
        let mut desk = Desk {
            ring,
            wave,
            basin,
            slot,
            peer,
        };
        fill([&server, &desk.peer]);
        let first = [Word::Short, Word::Came, Word::Came, Word::Came];
        let last = [Word::Came, Word::Came, Word::Came, Word::Short];
        for next in [queue::Next::Now, queue::Next::Wait] {
            assert_eq!(desk.ask(Place::Behind(next)), first, "behind, {next:?}");
            assert_eq!(desk.ask(Place::Before(next)), first, "before, {next:?}");
            assert_eq!(desk.ask(Place::Amid(next)), first, "amid, {next:?}");
        }
        assert_eq!(
            desk.ask(Place::Front(queue::Next::Now)),
            last,
            "its bytes lie there"
        );
        let Self(waits) = self;
        let want = if waits { first } else { last };
        assert_eq!(
            desk.ask(Place::Front(queue::Next::Wait)),
            want,
            "asked to wait first"
        );
        End::ask(desk.ring, slot);
        End::over(desk.ring);
    }
}

/// fills both small buffers until no late acknowledgement makes room
fn fill([server, peer]: [&net::TcpStream; 2]) {
    use dope_sys::socket::option::Kind;
    use libc::{SO_RCVBUF, SO_SNDBUF, SOL_SOCKET};
    Kind::set(server.as_fd(), SOL_SOCKET, SO_SNDBUF, &[4096]).expect("a small buffer");
    Kind::set(peer.as_fd(), SOL_SOCKET, SO_RCVBUF, &[4096]).expect("a small window");
    server.set_nonblocking(true).expect("no waiting");
    let (mut stream, mut calm) = (server, 0);
    while calm < 20 {
        use std::{thread::sleep, time::Duration};
        calm += 1;
        while stream.write(&[b'.'; TX]).is_ok() {
            calm = 0;
        }
        sleep(Duration::from_millis(5));
    }
}

/// completions follow the queue, with armed receives last, so a send behind its own receive is reported late
#[test]
fn order() {
    let mut store = [
        common::Setup::room::<2, { TX as u32 + 16 }>(),
        common::Setup::room::<8, { 2 * RX as u32 }>(),
    ];
    let own = Run(true);
    queue::Ring::<dope::native::Engine>::mount(&PLAN, &mut store, own).expect("ring");
    let soft = Run(false);
    queue::Ring::<sealed::Engine>::mount(&PLAN, &mut store, soft).expect("ring of calls");
}
