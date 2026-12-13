use dope_core::io::{
    socket::msg,
    transfer,
    transfer::{Len, progress},
};
use o3::{
    base::Zero,
    buffer::raw::{Chunks as _, Scatter as _},
};

use crate::common::file::Offer as _;
use std::{array, ops::ControlFlow};

pub mod common;

#[test]
fn admission_bounds() {
    assert_eq!(Len::try_new(0), Ok(Len::ZERO));
    assert_eq!(Len::try_new(transfer::MAX_BYTES), Ok(Len::MAX));
    let excess = transfer::MAX_BYTES + 1;
    assert_eq!(
        Len::try_new(excess).err().expect("overflow").actual(),
        excess
    );
    assert_eq!(transfer::NonZero::try_from(Len::ZERO), Err(Zero));
    let len = Len::fixed::<7>();
    assert_eq!(
        transfer::NonZero::try_from(len).map(Len::from_nonzero),
        Ok(len)
    );
}

#[test]
fn positive_sum_bounds() {
    let one = transfer::NonZero::fixed::<1>();
    let max = transfer::NonZero::fixed_size::<{ transfer::MAX_BYTES }>();
    for length in [one, max] {
        assert_eq!(length.checked_add(Len::ZERO), Ok(length));
    }
    assert_eq!(
        one.checked_add(Len::fixed::<{ transfer::MAX_BYTES - 1 }>()),
        Ok(max)
    );
    for extra in [Len::fixed::<1>(), Len::MAX] {
        let cause = max.checked_add(extra).err().expect("overflow");
        assert_eq!(cause.actual(), transfer::MAX_BYTES + extra.into_raw());
    }
}

#[test]
fn distinguishes_exhaustion() {
    let one = Len::fixed::<1>();
    let two = Len::fixed::<2>();
    assert_eq!(two.checked_sub(one), Some(one));
    assert_eq!(one.checked_sub(one), Some(Len::ZERO));
    assert_eq!(one.checked_sub(two), None);
}

#[test]
fn progress_keeps_bounds() {
    let part = Len::fixed::<3>();
    let tail = Len::fixed::<4>();
    let excess = Len::fixed::<5>();
    let total = Len::fixed::<7>();
    let over = Len::fixed::<8>();
    let mut state = progress::State::new(total);
    let next = state.try_extend(part).expect("prefix");
    assert_eq!((state.left(), next.len(), next.left()), (total, part, tail));
    let error = state.try_extend(over).err().expect("capacity");
    assert_eq!((error.requested(), error.available()), (over, total));

    assert_eq!(state.try_advance(Len::ZERO), Ok(ControlFlow::Continue(())));
    assert_eq!(state.left(), total);
    assert_eq!(state.try_advance(part), Ok(ControlFlow::Continue(())));
    assert_eq!(state.left(), tail);
    let error = state.try_advance(excess).err().expect("excess");
    assert_eq!((error.requested(), error.available()), (excess, tail));
    assert_eq!(state.try_advance(tail), Ok(ControlFlow::Break(())));
    assert_eq!(state.left(), tail);
}

#[test]
fn scatter_commits_prefix() {
    let source = b"abcdefgh";
    let mut cursor = source.as_slice();
    for (limit, start, end) in [(Len::fixed::<3>(), 0, 3), (Len::fixed::<7>(), 3, 8)] {
        let mut budget = progress::State::new(limit);
        let part = budget.scatter(&mut cursor).expect("prefix");
        let bytes = &source[start..end];
        assert_eq!(part.bytes(), bytes);
        assert_eq!(part.bytes().as_ptr(), bytes.as_ptr());
        assert_eq!(budget.len().into_raw(), bytes.len());
        let left = limit.into_raw() - bytes.len();
        assert_eq!(budget.left().into_raw(), left);
        assert_eq!(budget.is_empty(), left == 0);
        assert_eq!(cursor, &source[end..]);
        assert!(budget.scatter(&mut cursor).is_none());
        assert_eq!(budget.left().into_raw(), left);
        assert_eq!(cursor, &source[end..]);
    }
}

#[test]
fn prefix_limits() {
    let mut source = msg::Storage::default();
    let graph = source.message([b"ab", b"cdef"]);
    let mut target = msg::Storage::<1>::default();
    let mut prefix = target.prefix(Len::fixed::<5>());
    assert!(prefix.append(graph.chunks()).is_break());
    let first = prefix.finish().contiguous().expect("one slot");
    assert_eq!(first.as_slice(), b"ab");

    let mut target = msg::Storage::<3>::default();
    let mut prefix = target.prefix(Len::fixed::<3>());
    assert!(prefix.append(graph.chunks()).is_break());
    let retained = prefix.finish();
    assert_eq!(retained.bytes(), Len::fixed::<3>());
    let mut cursor = retained.cursor(2).expect("clipped suffix");
    assert_eq!(cursor.take_bytes(4).next().expect("byte").bytes(), b"c");
}

#[test]
fn direct_prefix() {
    let mut target = msg::Storage::<2>::default();
    let body = b"abc".as_slice();
    let mut prefix = target.prefix(Len::fixed::<3>());
    let view = prefix.body(body, true).expect("direct");
    assert_eq!(view.as_slice().as_ptr(), body.as_ptr());
    assert!(prefix.finish().bytes().is_zero());

    let mut prefix = target.prefix(Len::fixed::<4>());
    assert!(prefix.append(b"h".as_slice()).is_continue());
    assert!(prefix.body(body, true).is_none());
    let graph = prefix.finish();
    assert_eq!(graph.bytes(), Len::fixed::<4>());
    assert!(graph.contiguous().is_none());
}

#[test]
fn offset_keeps_owner() {
    let mut input = msg::Storage::default();
    let cursors: [_; 7] = {
        let graph = input.message([b"", b"ab", b"", b"cdef", b""]);
        assert!(graph.contiguous().is_none());
        assert!(graph.cursor(7).is_none());
        array::from_fn(|offset| graph.cursor(offset).expect("bounded offset"))
    };
    let mut chunks = cursors[0];
    assert!(
        chunks
            .take_bytes(3)
            .map(|part| part.bytes())
            .eq([b"ab".as_slice(), b"c"])
    );
    assert_eq!(chunks.remaining(), 3);
    let suffix = chunks
        .take_bytes(usize::MAX)
        .next()
        .expect("remaining chunk");
    assert_eq!(suffix.bytes(), b"def");
    assert_eq!(chunks.remaining(), 0);
    for (offset, mut cursor) in cursors.into_iter().enumerate() {
        assert!(
            cursor
                .take_bytes(usize::MAX)
                .flat_map(|part| part.bytes())
                .eq(&b"abcdef"[offset..])
        );
        assert_eq!(cursor.remaining(), 0);
    }
}

#[test]
fn contiguous_keeps_owner() {
    let mut input = msg::Storage::default();
    let bytes = b"ab";
    let view = input
        .message([bytes, b""])
        .contiguous()
        .expect("sole descriptor");
    assert_eq!(view.as_slice().as_ptr(), bytes.as_ptr());
    assert_eq!(view.as_slice(), bytes);
    assert_eq!(view.len(), Len::fixed::<2>());

    let empty = input.message([b"", b""]);
    assert!(empty.contiguous().is_none());

    let mut input = msg::Storage::default();
    let graph = input.message([b"", b"ab", b"c", b"", b"def", b""]);
    assert_eq!(graph.bytes(), Len::fixed::<6>());
    assert!(graph.chunks().take_bytes(6).map(|part| part.bytes()).eq([
        b"ab".as_slice(),
        b"c",
        b"def"
    ]));
}
