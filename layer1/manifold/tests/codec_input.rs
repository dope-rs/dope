pub mod common;

use std::num::NonZero;

use dope_manifold::client::session::{codec::Step, response};
use dope_core::io::transfer;
use o3::buffer::{Input, storage};

use crate::common::{
    contract::codec::Cursor,
    resident::try_with_budget,
};

#[test]
fn borrows_receive_chunk() {
    let mut bytes = storage::Shared::try_copy(b"borrowed").expect("borrowed storage");
    let expected = bytes.as_ptr();
    let count = NonZero::new(bytes.len()).expect("non-empty input must yield an item");
    let input = Input::from(&mut bytes)
        .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        .expect("complete borrowed prefix");
    let head = input.view();
    assert_eq!(head.as_slice().as_ptr(), expected);
    assert_eq!(head.as_slice(), b"borrowed");
    assert!(Step::item(input, response::Direct::Committed).has_consumed() && bytes.is_empty());
}

#[test]
fn plans_prefix_payload() {
    let mut bytes = storage::Shared::try_copy(b"xxpayloadxx").expect("source storage");
    let source = bytes.as_ptr().wrapping_add(2);
    try_with_budget(7, |budget| {
        let input = Input::from(&mut bytes)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(2, NonZero::new(9).expect("prefix end"))
            .expect("the codec range must be in bounds");
        let deferred = input.defer(&budget);
        assert_eq!(deferred.as_slice().as_ptr(), source);
        assert_eq!(deferred.as_slice(), b"payload");
    })
    .expect("resident budget");
}

#[test]
fn defers_receive_chunk() {
    let mut bytes = Cursor(*b"bytes");
    let expected = bytes.0.as_ptr();
    let count = NonZero::new(bytes.0.len()).expect("non-empty input must yield its deferred chunk");
    try_with_budget(0, |budget| {
        let input = Input::from(&mut bytes)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
            .expect("deferred byte range");
        let head = input.defer(&budget);
        assert_eq!(head.as_slice().as_ptr(), expected);
        assert_eq!(head.as_slice(), b"bytes");
        assert_eq!(input.left(), 0);
    })
    .expect("resident budget");
}
