use dope::queue;
use dope_sys::ring;
use o3::proof::region;

pub mod common;

const PLAN: ring::Plan = common::Setup::plan::<4, 8, 2>();

struct Mount;

impl queue::Field for Mount {
    const ID: u8 = 1;
}

impl queue::Size for Mount {
    const SIZE: usize = 4096;
}

impl queue::Start for Mount {
    type Store = queue::Room;
    type Bed<'d> = ();
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        let field = ring.lease::<Self>().expect("receive field");
        use dope::queue::Basin;
        let mut basin =
            Basin::<_, 1024>::open(field, room.bytes(), ring).expect("register windows");
        basin.once();
    }
}

fn counts() -> (usize, usize) {
    use std::fs::{read_dir, read_to_string};
    let files = read_dir("/proc/self/fd").expect("files").count();
    let maps = read_to_string("/proc/self/maps").expect("maps");
    (files, maps.lines().count())
}

#[test]
fn again() {
    use std::{num::NonZeroU32, path::Path};
    if !Path::new("/proc/self/maps")
        .try_exists()
        .expect("probe process maps")
    {
        return;
    }
    use dope_sys::{System, kernel::Error, ring::Refuse};
    let before = counts();
    for _ in 0..12 {
        <queue::Ring>::mount(&PLAN, &mut common::Setup::room::<1024, 8192>(), Mount)
            .expect("mount");
    }
    assert_eq!(counts(), before);
    let limit = System::limit().expect("limit").rlim_cur;
    let files = NonZeroU32::new(u32::try_from(limit + 1).expect("limit")).expect("table");
    let plan = ring::Plan { files, ..PLAN };
    let Err(Refuse::Files(cause)) =
        <queue::Ring>::mount(&plan, &mut common::Setup::room::<1024, 8192>(), Mount)
    else {
        panic!("expected table refusal");
    };
    assert_eq!(cause, Error::EMFILE);
    assert_eq!(counts(), before);
}
