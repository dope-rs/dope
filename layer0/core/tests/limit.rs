use dope::limit;
use std::{fs, num, path};

pub mod common;

fn count(n: u32) -> num::NonZeroU32 {
    num::NonZeroU32::new(n).expect("positive")
}

fn files() -> libc::rlimit {
    dope_sys::System::limit().expect("limit")
}

#[test]
fn children() {
    for name in ["raised", "cut", "trim"] {
        use dope_test::Child;
        Child::new(name).lives();
    }
}

fn size() -> Option<u32> {
    let status = fs::read_to_string("/proc/self/status").ok()?;
    let size = status
        .lines()
        .find_map(|line| line.strip_prefix("FDSize:"))?;
    size.trim().parse().ok()
}

/// resident pages of this process
fn pages() -> Option<usize> {
    let text = fs::read_to_string("/proc/self/statm").ok()?;
    text.split(' ').nth(1)?.parse().ok()
}

/// freed blocks between live ones stay in the heap until it is trimmed
#[test]
#[ignore = "a child"]
fn trim() {
    let blocks: Vec<_> = (0..1000)
        .map(|_| (vec![1u8; 100_000], Box::new([1u8; 200])))
        .collect();
    let (large, small): (Vec<_>, Vec<_>) = blocks.into_iter().unzip();
    drop(large);
    let before = pages();
    dope_sys::System::trim();
    assert!(
        before.is_none() || pages() < before.map(|count| count / 2),
        "{before:?} {:?}",
        pages()
    );
    drop(small);
}

#[test]
#[ignore = "a child"]
fn raised() {
    use dope_sys::ring::{Depth, Plan, raw::Port};
    use native::Engine;
    let mut cap = files();
    cap.rlim_cur = 64;
    dope_sys::System::raise(&cap).expect("set");
    let table = limit::Table::claim(4, 1000).expect("claim");
    assert_eq!((table.places, table.more), (count(1005), 1000));
    assert!(size().is_none_or(|size| size >= 1005), "{:?}", size());
    let now = files();
    assert_eq!((now.rlim_cur, now.rlim_max), (1005, cap.rlim_max));
    Port::<Engine>::open(&Plan {
        entries: Depth::fixed::<8>(),
        returns: Depth::fixed::<16>(),
        files: table.places,
    })
    .expect("open");
    limit::Table::claim(1, 1).expect("smaller");
    assert_eq!(files().rlim_cur, 1005);
}

#[test]
#[ignore = "a child"]
fn cut() {
    use dope::limit::Refuse;
    dope_sys::System::raise(&libc::rlimit {
        rlim_cur: 30,
        rlim_max: 40,
    })
    .expect("set");
    let table = limit::Table::claim(4, 1000).expect("claim");
    assert_eq!((table.places, table.more), (count(40), 35));
    let full = limit::Table::claim(39, 5).expect("exact");
    assert_eq!((full.places, full.more), (count(40), 0));
    let none = limit::Table::claim(40, 5);
    assert_eq!(
        none,
        Err(Refuse::Short {
            need: 41,
            limit: 40
        })
    );
}

#[test]
fn whole() {
    let table = limit::Table::claim(2, 99).expect("claim");
    assert_eq!(table.more, 99);
    let fixed = limit::Table::claim(2, 0).expect("fixed");
    assert_eq!(fixed.more, 0);
}

#[test]
fn least() {
    use common::Setup;
    use std::fs::write;
    let root = Setup::dir("limit");
    for (dir, value) in [
        ("a", "max"),
        ("a/b", "4096"),
        ("a/b/c", "9000"),
        ("a/d", "word"),
    ] {
        use std::fs::create_dir_all;
        let path = root.join(dir);
        create_dir_all(&path).expect("directory");
        write(path.join("memory.max"), value).expect("file");
    }
    let paths = ["a/b/c", "a", "a/d", "x/y"];
    let limits = || paths.map(|dir| limit::Memory::within::<false>(&root, path::Path::new(dir)));
    let before = limits();
    let leaf = root.join("a/b/c");
    let left = || limit::Memory::within::<true>(&root, path::Path::new("a/b/c"));
    assert_eq!(
        limit::Memory::within::<true>(&root, path::Path::new("a")),
        None
    );
    assert_eq!(left(), None);
    write(leaf.join("memory.current"), "6750").expect("quarter");
    write(leaf.join("memory.stat"), "active_file 1000\n").expect("cache");
    assert_eq!(left(), Some(2250));
    let parent = root.join("a/b");
    write(parent.join("memory.current"), "4000").expect("usage");
    write(
        parent.join("memory.stat"),
        "anon 1000\ninactive_file 200\nactive_file 300\nfile 500\n",
    )
    .expect("cache");
    assert_eq!(left(), Some(596));
    write(leaf.join("memory.current"), "9600").expect("over");
    assert_eq!(left(), Some(400));
    write(leaf.join("memory.current"), "11000").expect("over");
    assert_eq!(left(), Some(0));
    write(root.join("memory.max"), "8192").expect("top");
    let after = limits();
    assert_eq!(before, [Some(4096), None, None, None]);
    let top = Some(8192);
    assert_eq!(after, [Some(4096), top, top, top]);
    write(root.join("a/memory.high"), "2048").expect("high");
    let high = Some(2048);
    assert_eq!(limits(), [high, high, high, top]);
    write(root.join("a/memory.high"), "max").expect("none");
    assert_eq!(limits(), after);
}

#[test]
fn left() {
    let bytes = limit::Memory::left();
    assert_eq!(bytes.is_some(), path::Path::new("/proc/meminfo").exists());
    assert!(bytes <= limit::Memory::current());
}

#[test]
fn memory() {
    let bytes = limit::Memory::current();
    assert_eq!(bytes.is_some(), path::Path::new("/proc/meminfo").exists());
    assert_ne!(bytes, Some(0));
}

/// what is promised to strangers never passes seven eighths of the memory, by whichever door they come
#[test]
fn purse() {
    use dope::limit::{House, Need, Purse};
    const SOCKET: u64 = 4 << 10;
    let need = Need {
        rest: [4_660, 8_756],
        work: 6 << 10,
        window: 2 * (33_100 + 65_700),
    };
    let doors = need.rest.map(House::row);
    for size in [64 << 20, 512 << 20, 4 << 30, 64 << 30] {
        for workers in [1, 2, 16, 128] {
            for wanted in [1, 1_000, 16_384, 65_536] {
                let cut = Purse::cut(size, count(workers), count(wanted), need);
                let House { rows, seats, .. } = cut.house;
                let seat = u64::from(cut.house.seat);
                for row in doors.map(u64::from) {
                    // so many come in by this door
                    let come = u64::from(rows).min(cut.house.most / row);
                    let all = come * row + u64::from(seats) * seat;
                    assert!(all <= cut.house.size, "{size} {workers} {wanted} {cut:?}");
                }
                assert!(seats == rows || rows <= wanted && rows > 2 * seats.min(8));
                let place = SOCKET + House::COME;
                let tail = SOCKET + House::GONE;
                let least = u64::from(cut.line.get()).saturating_sub(u64::from(cut.tails));
                assert!(least <= 64 && u64::from(cut.tails) == u64::from(seats).div_ceil(8));
                // the last seat of eight takes a whole place in the line and among the tails
                let part = place + tail;
                let rooms = (512 << 10) + u64::from(cut.windows) * u64::from(need.window);
                let all = cut.house.size + cut.pool + least * place + rooms + part;
                let some = part + (512 << 10) + place + u64::from(need.window);
                assert!(
                    u64::from(workers) * all
                        <= (size - size / 8).max(u64::from(workers) * some)
                            + u64::from(workers) * part,
                    "{size} {workers} {wanted} {cut:?}"
                );
                assert!(rows <= wanted && cut.windows.is_power_of_two());
            }
        }
    }
    let cut = |size, workers, wanted| Purse::cut(size, count(workers), count(wanted), need);
    // a small house has a seat for each, a full one for some, and never for less than two
    assert_eq!(
        [2, 9_000].map(|wanted| cut(4 << 30, 2, wanted).house.seats),
        [2, 9_000]
    );
    let four = cut(4 << 30, 2, 65_536);
    assert!((23_500..24_500).contains(&four.house.rows), "{four:?}");
    assert!((3_000..3_200).contains(&four.house.seats), "{four:?}");
    assert_eq!(four.windows, 256);
    let tiny = cut(4 << 20, 2, 65_536).house;
    assert!(tiny.rows > 2 && tiny.seats == 2, "{tiny:?}");
    // a small house in a large box has a door for a crowd
    let line = |wanted| cut(4 << 30, 1, wanted).line.get();
    assert_eq!([64, 512, 4_096].map(line), [64, 64, 512]);
    assert!((1..64).contains(&cut(64 << 20, 1, 8).line.get()));
}
