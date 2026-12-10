use dope_core::io::{
    socket::msg,
    transfer,
    transfer::{Len, progress},
};
use o3::buffer::raw::{Chunks as _, Scatter as _};

use crate::common::file::Offer;
use std::array;

pub mod common;

#[test]
fn admission_bounds() {
    assert_eq!(Len::try_new(0), Ok(Len::ZERO));
    assert_eq!(Len::try_new(transfer::MAX_BYTES), Ok(Len::MAX));
    let observed = Len::try_new(transfer::MAX_BYTES + 1);

    assert!(matches!(observed, Err(cause) if cause.actual() == transfer::MAX_BYTES + 1));
}

#[test]
fn positive_sum_bounds() {
    let one = transfer::NonZero::fixed::<1>();
    let max = transfer::NonZero::fixed_size::<{ transfer::MAX_BYTES }>();

    assert_eq!(one.checked_add(Len::ZERO), Ok(one));
    assert_eq!(max.checked_add(Len::ZERO), Ok(max));
    assert_eq!(
        one.checked_add(Len::fixed::<{ transfer::MAX_BYTES - 1 }>()),
        Ok(max)
    );
    assert!(matches!(
        max.checked_add(Len::fixed::<1>()),
        Err(cause) if cause.actual() == transfer::MAX_BYTES + 1
    ));
    assert!(matches!(
        max.checked_add(Len::MAX),
        Err(cause) if cause.actual() == 2 * transfer::MAX_BYTES
    ));
}

#[test]
fn distinguishes_exhaustion() {
    let partial = Len::fixed::<2>().checked_sub(Len::fixed::<1>());

    assert_eq!(partial, Some(Len::fixed::<1>()));
    assert_eq!(
        Len::fixed::<1>().checked_sub(Len::fixed::<1>()),
        Some(Len::ZERO)
    );
    assert!(Len::fixed::<1>().checked_sub(Len::fixed::<2>()).is_none());
}

#[test]
fn progress_keeps_bounds() {
    let state = progress::State::new(Len::fixed::<7>());
    let next = state.try_extend(Len::fixed::<3>()).expect("prefix");
    assert!(state.left() == Len::fixed::<7>());
    assert!(next.left() == Len::fixed::<4>());
    assert!(next.len() == Len::fixed::<3>());

    let Err(cause) = state.try_extend(Len::fixed::<8>()) else {
        unreachable!("capacity");
    };
    assert!(cause.requested() == Len::fixed::<8>());
    assert!(cause.available() == Len::fixed::<7>());
}

#[test]
fn completes_prefix() {
    use progress::raw::Confirmed;

    let mut state = progress::State::new(Len::fixed::<7>());
    let prefix = Len::fixed::<3>();
    assert!(Confirmed::within(Len::fixed::<4>(), prefix).is_none());
    let (credit, _) = Confirmed::within(Len::ZERO, prefix).expect("zero completion");
    assert!(unsafe { credit.advance(&mut state) }.is_continue());
    assert_eq!(state.left(), Len::fixed::<7>());

    let (credit, _) = Confirmed::within(prefix, prefix).expect("submitted prefix");
    assert!(unsafe { credit.advance(&mut state) }.is_continue());
    assert_eq!(state.left(), Len::fixed::<4>());

    let tail = state.left();
    let (credit, _) = Confirmed::within(tail, tail).expect("remaining extent");
    assert!(unsafe { credit.advance(&mut state) }.is_break());
}

#[test]
fn scatter_commits_prefix() {
    let source = b"abcdefgh";
    let mut cursor = source.as_slice();
    let mut budget = progress::State::new(Len::fixed::<3>());
    let part = budget.scatter(&mut cursor).expect("bounded prefix");
    assert_eq!(part.bytes(), b"abc");
    assert_eq!(part.bytes().as_ptr(), source.as_ptr());
    assert!(budget.len() == Len::fixed::<3>());
    assert!(budget.is_empty());
    assert_eq!(cursor, b"defgh");
    assert!(budget.scatter(&mut cursor).is_none());
    assert_eq!(cursor, b"defgh");

    let mut retry = progress::State::new(Len::fixed::<7>());
    let part = retry.scatter(&mut cursor).expect("remaining prefix");
    assert_eq!(part.bytes(), b"defgh");
    assert_eq!(part.bytes().as_ptr(), source.as_ptr().wrapping_add(3));
    assert!(retry.len() == Len::fixed::<5>());
    assert!(retry.left() == Len::fixed::<2>());
    assert!(retry.scatter(&mut cursor).is_none());
    assert!(retry.left() == Len::fixed::<2>());
}

#[test]
fn offset_keeps_owner() {
    let mut input = msg::raw::Storage::default();
    let cursors: [_; 7] = {
        let graph = Offer::message(&mut input, [b"", b"ab", b"", b"cdef", b""]);
        assert!(graph.contiguous().is_none());
        assert!(graph.cursor(7).is_none());
        array::from_fn(|offset| graph.cursor(offset).expect("bounded offset"))
    };
    let mut chunks = cursors[0];
    let prefix: Vec<_> = chunks.take_bytes(3).map(|part| part.bytes()).collect();
    assert_eq!(prefix, [b"ab".as_slice(), b"c"]);
    assert_eq!(chunks.remaining(), 3);
    let suffix = chunks
        .take_bytes(usize::MAX)
        .next()
        .expect("remaining chunk");
    assert_eq!(suffix.bytes(), b"def");
    assert_eq!(chunks.remaining(), 0);
    for (offset, mut cursor) in cursors.into_iter().enumerate() {
        let bytes: Vec<_> = cursor
            .take_bytes(usize::MAX)
            .flat_map(|part| part.bytes())
            .copied()
            .collect();
        assert_eq!(bytes, b"abcdef"[offset..]);
        assert_eq!(cursor.remaining(), 0);
    }
}

#[test]
fn contiguous_keeps_owner() {
    let mut input = msg::raw::Storage::default();
    let bytes = b"ab";
    let view = Offer::message(&mut input, [bytes, b""])
        .contiguous()
        .expect("sole descriptor");
    assert_eq!(view.as_slice().as_ptr(), bytes.as_ptr());
    assert_eq!(view.as_slice(), bytes);
    assert_eq!(view.len(), Len::fixed::<2>());
}

#[test]
fn vectored_offers() {
    use std::io::ErrorKind::WouldBlock;

    let mut input = msg::raw::Storage::default();
    let mut cursor = Offer::message(&mut input, [b"", b"ab", b"c", b"", b"def", b""]).chunks();
    let empty: &[&[u8]] = &[];
    let cases = [
        (0, empty, Err(WouldBlock)),
        (6, &[b"ab", b"c", b"def"], Ok(1)),
        (4, &[b"b", b"c", b"de"], Ok(0)),
        (4, &[b"b", b"c", b"de"], Err(WouldBlock)),
        (1, &[b"b"], Ok(1)),
        (1, &[b"c"], Ok(1)),
        (2, &[b"de"], Ok(1)),
        (6, &[b"ef"], Ok(9)),
    ];
    for (cap, chunks, result) in cases {
        let offered = cap.min(cursor.remaining());
        let mut writer = Offer {
            chunks: Some(chunks),
            result,
        };
        let written = cursor.write(Len::try_new(cap).expect("limit"), &mut writer);
        assert_eq!(
            written.map(Len::into_raw).map_err(|error| error.kind()),
            result.map(|n| n.min(offered))
        );
        assert!(writer.chunks.is_none());
    }
    assert_eq!(cursor.remaining(), 0);
}
