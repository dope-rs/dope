use {
    dope_core::io::transfer,
    dope_manifold::network::conn::egress::{self, pair},
    dope_net::link::egress::{
        Charge,
        data::{self, raw::Payload as _},
    },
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
    let pool = pool::Pool::try_new(1, 16);
    let pool = (pool).expect("required fixture outcome");
    {
        let prefix = (pool.cursor()).expect("prefix slot missing");
        let body: storage::Shared = storage::Shared::new();
        let result = pair::Source::try_new(prefix, body);
        let rejected = result.err().expect("assertion failed: result.is_err()");
        let (mut prefix, body, cause) = rejected.into_parts();
        assert!(prefix.as_ref().is_empty());
        assert!(body.as_ref().is_empty());
        assert!(matches!(cause, pair::Error::Empty(_)));
        let append = prefix.try_append(b"recovered");
        let append = (append).expect("required fixture outcome");
        append.commit();
        let retry = pair::Source::try_new(prefix, body)
            .ok()
            .expect("retry pair");
        assert!(retry.geometry().wire() == transfer::NonZero::fixed::<9>());
    }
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
        let mut prefix = pool.cursor().expect("prefix slot");
        prefix.try_append(head).expect("prefix bytes").commit();
        let resident = buffer::Residency::resident(&prefix) + buffer::Residency::resident(&body);
        let pair = pair::Source::try_new(prefix, body).ok().expect("pair");
        let charge = pair.as_inner().charge();
        assert_eq!(charge.logical_bytes, logical);
        assert_eq!(charge.owners, owners);
        assert_eq!(charge.resident_bytes, resident);
        assert_eq!(Charge::of(pair.as_inner()), pair.charge());
        assert!(egress::NonEmpty::<_, bound::AtMost<0>>::try_bound(pair.into_inner()).is_err());
    }
}

#[test]
fn resumes_split_edges() {
    let pool = pool::Pool::try_new(1, 16).expect("prefix pool");
    let bytes = b"abcdef";
    for split in [0, 2, 6] {
        let mut prefix = pool.cursor().expect("prefix slot");
        prefix
            .try_append(&bytes[..split])
            .expect("prefix bytes")
            .commit();
        let body = storage::Shared::<resident::State<'_>>::from(&bytes[split..]);
        let head_ptr = prefix.as_ref().as_ptr();
        let body_ptr = body.as_ref().as_ptr();
        let ((), activity) = Tracker::usage(|| {
            let pair = pair::Source::try_new(prefix, body)
                .map_err(|rejected| rejected.into_parts().2)
                .expect("pair");
            let payload = pair.as_inner();
            assert!(pair.geometry().wire() == transfer::NonZero::fixed::<6>());
            assert_eq!(payload.charge().resident_bytes, 16);
            let mut position = ();
            for start in 0..bytes.len() {
                let offset = transfer::Len::try_new(start).expect("offset");
                // SAFETY: this position belongs to the unchanged pair and start is below its length.
                let mut cursor =
                    unsafe { payload.resume(&mut position, data::Offset::from_len(offset)) };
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
        assert_eq!(activity, (0, 0));
        assert_eq!(pool.available(), 1);
    }
}
