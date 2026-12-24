use dope_sys::ring;
use std::{ptr, sync::atomic};

type Index = ptr::NonNull<atomic::AtomicU32>;

fn ends(memory: &ring::raw::Memory) -> (ptr::NonNull<u8>, Index, Index) {
    // SAFETY: two indices and the rows behind them inside one mapping
    unsafe {
        let base = memory.base();
        (base.add(64), base.cast(), base.add(4).cast())
    }
}

#[test]
fn entries() {
    use dope_sys::ring::raw::Cell;
    let depth = ring::Depth::fixed::<4>();
    let memory = ring::raw::Memory::reserve(4096).expect("memory");
    let (rows, head, tail) = ends(&memory);
    // SAFETY: one plane for each side of zeroed rows
    let (mut ours, mut theirs) =
        unsafe { ring::raw::Plane::pair(rows.cast::<Cell>(), depth, head, tail) };
    let mut word = 0;
    for _round in 0..5 {
        assert_eq!((ours.room(), ours.held()), (4, 0));
        for _ in 0..3 {
            use dope_sys::ring::raw::{Entry, READ};
            let entry = Entry {
                word,
                ..Entry::new(READ, 9)
            };
            // SAFETY: the place is free, and the cell is one of the four in this mapping
            let cell = unsafe {
                ours.push(entry);
                let at = rows.cast::<Cell>().add((word & 3) as usize);
                at.cast::<Entry>().read()
            };
            assert_eq!(cell.word, word);
            word += 1;
        }
        theirs.look();
        assert!(theirs.next().is_none());
        ours.publish();
        assert!(theirs.next().is_none());
        theirs.look();
        for back in (1..=3).rev() {
            let entry = theirs.next().expect("published");
            assert_eq!((entry.word, entry.file), (word - back, 9));
        }
        assert!(theirs.next().is_none());
        assert_eq!(ours.room(), 1);
        ours.taken(3);
        theirs.publish();
    }
}

#[test]
fn returns() {
    use dope_sys::ring::{Full, raw::Return};
    use std::sync::atomic::Ordering;
    let depth = ring::Depth::fixed::<2>();
    let memory = ring::raw::Memory::reserve(4096).expect("memory");
    let (rows, head, tail) = ends(&memory);
    // SAFETY: one plane for each side of zeroed rows
    let (mut kernel, mut ours) = unsafe {
        use std::cell::Cell;
        ring::raw::Plane::pair(rows.cast::<Cell<Return>>(), depth, head, tail)
    };
    let row = |word| Return {
        word,
        value: 0,
        flags: 0,
    };
    assert_eq!((kernel.room(), ours.room()), (2, 0));
    assert_eq!(kernel.answer(row(1)), Ok(()));
    assert_eq!(kernel.answer(row(2)), Ok(()));
    assert_eq!(kernel.answer(row(3)), Err(Full));
    ours.look();
    assert_eq!((kernel.held(), ours.room()), (2, 0));
    kernel.publish();
    ours.look();
    assert_eq!(ours.room(), 2);
    // SAFETY: the index of the reader, who has read one row
    unsafe { head.as_ref() }.store(1, Ordering::Release);
    assert_eq!(kernel.answer(row(3)), Ok(()));
    assert_eq!(kernel.answer(row(4)), Err(Full));
    // SAFETY: a published row
    let last = unsafe { rows.cast::<Return>().read() };
    assert_eq!(last.word, 3);
}
