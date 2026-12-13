use {
    common::contract::chain::Fill as _,
    dope_core::io::transfer,
    dope_manifold::network::conn::egress,
    dope_net::link::egress::data::{self, Payload as _, pair},
    dope_test::alloc::Tracker,
    o3::buffer::{
        self, pool,
        raw::Scatter,
        resident::{self, bound},
        storage,
    },
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retains_empty_owners() {
    let pool = pool::Pool::try_new(1, 16).expect("prefix pool");
    let prefix = pool.cursor().expect("prefix");
    let body: storage::Shared = storage::Shared::new();
    let (mut prefix, body, cause) = egress::NonEmpty::try_pair(prefix, body)
        .err()
        .expect("empty pair")
        .into_parts();
    assert!(prefix.as_ref().is_empty() && body.as_ref().is_empty());
    assert!(matches!(cause, pair::Error::Empty(_)));
    prefix
        .try_append(b"recovered")
        .expect("recovered prefix")
        .commit();
    let retry = egress::NonEmpty::try_pair(prefix, body)
        .ok()
        .expect("retry");
    assert_eq!(retry.geometry().wire(), transfer::NonZero::fixed::<9>());
    drop(retry);
    assert_eq!(pool.available(), 1);
}

#[test]
fn remeasures_empty_owners() {
    let pool = pool::Pool::try_new(1, 16).expect("prefix pool");
    let mut body = storage::Shared::<resident::State<'_>>::from(
        storage::Shared::try_copy(b"body").expect("body storage"),
    );
    buffer::raw::Store::restrict(
        buffer::raw::Input::try_select(&mut body, 0..0).expect("empty body range"),
    );
    for (head, body, logical, owners) in [
        (
            &b""[..],
            storage::Shared::<resident::State<'_>>::from(&b"body"[..]),
            0,
            1,
        ),
        (&b"head"[..], body, 4, 2),
    ] {
        let prefix = pool.try_cursor(head).expect("prefix");
        let resident = buffer::Residency::resident(&prefix) + buffer::Residency::resident(&body);
        let pair = egress::NonEmpty::try_pair(prefix, body).ok().expect("pair");
        let (wire, charge) = pair.as_inner().measure::<true>();
        assert_eq!(wire, 4);
        assert_eq!(charge.logical, logical);
        assert_eq!(charge.owners, owners);
        assert_eq!(charge.resident, resident);
        assert_eq!(pair.as_inner().extent::<true>(), pair.charge());
        assert!(egress::NonEmpty::<_, bound::AtMost<0>>::try_bound(pair.into_inner()).is_err());
    }
}

#[test]
fn resumes_split_edges() {
    let pool = pool::Pool::try_new(1, 16).expect("prefix pool");
    let bytes = b"abcdef";
    for split in [0, 2, 6] {
        let prefix = pool.try_cursor(&bytes[..split]).expect("prefix");
        let body = storage::Shared::<resident::State<'_>>::from(&bytes[split..]);
        let head_ptr = prefix.as_ref().as_ptr();
        let body_ptr = body.as_ref().as_ptr();
        Tracker::no_alloc(|| {
            let pair = egress::NonEmpty::try_pair(prefix, body)
                .map_err(|rejected| rejected.into_parts().2)
                .expect("pair");
            let payload = pair.as_inner();
            assert_eq!(pair.geometry().wire(), transfer::NonZero::fixed::<6>());
            assert_eq!(payload.retained(), 16);
            for start in 0..bytes.len() {
                let offset = transfer::Len::try_new(start).expect("offset");
                let mut cursor = payload
                    .resume(data::Offset::from_len(offset))
                    .expect("pair suffix");
                let mut used = start;
                while cursor.remaining() != 0 {
                    let chunk = cursor.take_bytes(3).next().expect("nonempty suffix");
                    let part = chunk.bytes();
                    let end = used + part.len();
                    let expected = if used < split {
                        head_ptr.wrapping_add(used)
                    } else {
                        body_ptr.wrapping_add(used - split)
                    };
                    assert!(part.len() <= 3);
                    assert_eq!(part, &bytes[used..end]);
                    assert_eq!(part.as_ptr(), expected);
                    assert_eq!(cursor.remaining(), bytes.len() - end);
                    used = end;
                }
                assert_eq!(used, bytes.len());
            }
        });
        assert_eq!(pool.available(), 1);
    }
}
