use dope::queue;
use dope_sys::ring;
use o3::proof::region;
use std::os::unix::net;

pub mod common;

const SIZE: usize = 4096;
const PLAN: ring::Plan = common::Setup::plan::<4, 8, 2>();

struct Read(net::UnixStream);

impl queue::Field for Read {
    const ID: u8 = 1;
}

impl queue::Size for Read {
    const SIZE: usize = SIZE;
}

impl queue::Start for Read {
    type Store = queue::Room;
    type Bed<'d> = ();
    type Out = usize;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        (): &'d mut (),
    ) -> usize
    where
        Self: 'd,
    {
        use dope::queue::Basin;
        use std::os::fd::AsFd;
        let field = ring.lease::<Self>().expect("field");
        let mut basin = Basin::<_, 1>::open(field, room.bytes(), ring).expect("windows");
        basin.publish(1);
        basin.once();
        let stream = self.0;
        let slot = ring.files(1).expect("slot").at(0);
        ring.install(slot, stream.as_fd()).expect("install");
        let mut bytes = (0u32..).flat_map(u32::to_ne_bytes);
        let mut total = 0;
        loop {
            use crate::common::End;
            use dope::queue::{Next, One, Pick, Picked};
            let slots = common::Setup::slots::<One>(ring);
            let _ = basin.pick(slots, slot, 0, Next::Now, 0);
            let window = match basin.land(End::land(End::wait(ring).once::<Self, Pick>())) {
                (0, Picked::Came(came), _) => came.window,
                (0, Picked::Over(end), _) => {
                    end.expect("receive");
                    return total;
                }
                _ => panic!("a receive that stays"),
            };
            let data = window.as_ref();
            assert!(data.iter().copied().eq(bytes.by_ref().take(data.len())));
            total += data.len();
            basin.give(window);
            basin.publish(1);
        }
    }
}

struct Write(net::UnixStream);

impl Write {
    fn run(mut self) -> usize {
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let mut words = (0u32..).map(u32::to_ne_bytes);
        let mut count = 0;
        while start.elapsed() < Duration::from_secs(2) {
            use std::{array::from_fn, io::Write, thread::sleep};
            let block: [[u8; 4]; SIZE / 2] = from_fn(|_| words.next().expect("word"));
            self.0.write_all(block.as_flattened()).expect("burst");
            count += 2 * SIZE;
            sleep(Duration::from_micros(1));
        }
        count
    }
}

#[test]
fn burst() {
    use std::thread::scope;
    let (input, output) = net::UnixStream::pair().expect("pair");
    let read = Read(input);
    let (got, sent) = scope(|scope| {
        let writer = scope.spawn(|| Write(output).run());
        let mut room = common::Setup::room::<1, { 2 * SIZE as u32 }>();
        let got = <queue::Ring>::mount(&PLAN, &mut room, read).expect("mount");
        (got, writer.join().expect("writer"))
    });
    assert!(sent > 0);
    assert_eq!(got, sent);
}
