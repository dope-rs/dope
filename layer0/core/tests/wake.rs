use dope::wake;

pub mod common;

const LAST: u32 = (1 << 20) - 2;

#[test]
fn order() {
    let bell = wake::Bell::new().expect("bell");
    for row in [0, 5, 64, 4096, 65535, LAST] {
        bell.wake(row).wake();
    }
    assert_eq!(bell.next().ok(), Some(0));
    bell.wake(0).wake();
    for row in [5, 64, 4096, 65535, LAST, 0] {
        assert_eq!(bell.next().ok(), Some(row));
    }
    assert!(bell.next().is_err() && bell.is_empty());
}

#[test]
fn within() {
    let (bell, all) = (wake::Bell::new().expect("bell"), wake::At::FIRST.rows(0));
    for row in [10, 12, 200] {
        bell.wake(row).wake();
    }
    for (rows, row) in [
        (8..10, None),
        (8..16, Some(10)),
        (8..16, Some(12)),
        (8..16, None),
        (201..301, None),
        (200..201, Some(200)),
    ] {
        assert_eq!(bell.within(all, rows).ok(), row);
    }
    bell.wake(3).wake();
    assert!(!bell.is_empty());
    assert!(bell.within(all, 3..4).is_ok() && bell.within(all, 3..4).is_err());
    assert!(bell.is_empty());
    bell.again(all, 3);
    assert!(bell.within(all, 3..4).is_ok() && bell.heard(all, 3).eq([None]));
}

#[test]
fn parts() {
    let bell = wake::Bell::new().expect("bell");
    // rows of one word, of three, and one as wide as all streams of a connection
    for parts in [3, 63, 128, 1 << 20] {
        use dope::wake::Size;
        let first = wake::At::FIRST.after(Size::of(9, 0));
        let (all, last) = (first.rows(parts), parts - 1);
        let own = bell.wake(all.at(1));
        assert_eq!(own.at, first.after(Size::of(1, parts)));
        for part in [parts, 2, 0, 1, parts / 2] {
            own.part(part).wake();
        }
        bell.wake(all.at(2)).part(1).wake();
        for _ in 0..2 {
            assert_eq!(bell.within(all, 0..3).ok(), Some(1));
            bell.again(all, 1);
        }
        assert!(bell.within(all, 1..2).is_ok());
        let mut heard = vec![None, Some(0), Some(1), Some(parts / 2 - 1), Some(last)];
        heard.sort();
        heard.dedup();
        assert!(bell.heard(all, 1).eq(heard));
        assert!(bell.within(all, 1..2).is_err() && bell.heard(all, 1).next().is_none());
        assert!(!bell.is_empty());
        bell.clear(all, 2);
        assert!(bell.is_empty() && bell.heard(all, 2).next().is_none());
    }
}

#[test]
fn far() {
    let parts = 1 << 20;
    let (bell, all) = (
        wake::Bell::new().expect("bell"),
        wake::At::FIRST.rows(parts),
    );
    let mut seed = 7_u64;
    for round in 0..200 {
        let mut some: Vec<_> = (0..round % 40)
            .map(|_| {
                seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
                (seed >> 40) as u32 % (parts + 1)
            })
            .collect();
        for &part in &some {
            bell.wake(all.at(0)).part(part).wake();
        }
        some.sort();
        some.dedup();
        let some = some.into_iter().map(|part: u32| part.checked_sub(1));
        assert_eq!(bell.within(all, 0..1).is_ok(), some.len() != 0);
        assert!(bell.heard(all, 0).eq(some));
        assert!(bell.is_empty());
    }
}

#[test]
fn idle() {
    use dope_test::Child;
    Child::new("usage").lives();
}

#[test]
#[ignore = "child"]
fn usage() {
    use common::Pages;
    let before = Pages::now().0;
    let bells = [(); 32].map(|()| wake::Bell::new().expect("bell"));
    for bell in &bells {
        bell.wake(LAST).wake();
        assert_eq!(bell.next().ok(), Some(LAST));
    }
    let count = Pages::now().0 - before;
    assert!(count < 500, "{count} pages");
}
