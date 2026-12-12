use dope_net::link::egress::data::raw::Payload as _;
pub mod common;

use {
    crate::common::contract::chain::{A, B, D, Expected as _, Fill as _, LANE},
    dope_manifold::network::conn::egress::{
        NonEmpty,
        metadata::{
            arena::{Arena, Store},
            batch,
        },
    },
    dope_net::link::egress::{self, load},
    dope_test::alloc::Tracker,
    o3::{base::cell::region, buffer::pool},
    std::num::NonZero,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reservation_returns_all() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let bufs = pool::Pool::try_new(2, D.len()).expect("buffer fixture");
        let stored = Store::try_new(
            egress::Config::shared(egress::Credit::fixed::<1, { D.len() as u32 }>()),
            NonZero::<usize>::MIN,
        )
        .expect("metadata fixture");
        let arena = Arena::<pool::Cursor>::try_new(&token, stored).expect("arena fixture");
        let queue = arena.get(LANE).expect("lane fixture").queue();
        Tracker::no_alloc(|| {
            {
                let value = bufs.try_cursor(b"").expect("buffer fixture");
                let rejected = NonEmpty::try_new(value).err().expect("empty rejected");
                let (empty, cause) = rejected.into_parts();
                assert!(matches!(cause, load::Error::Empty(_)));
                assert!(empty.as_ref().is_empty());
                assert_eq!(empty.extent::<true>().bytes(), egress::WireBytes::ZERO);
            }

            {
                let owner = bufs.try_cursor(B).expect("buffer fixture");
                let load = NonEmpty::try_new(owner).ok().expect("nonempty");
                let plan = batch::Plan::new(
                    egress::Entries::new(1),
                    egress::Resident::new(D.len() as u32),
                )
                .expect("batch plan");
                let mut draft = batch::Draft::try_new(queue, &mut token, plan).expect("admission");
                draft.try_push(load).ok().expect("reserved payload");
            }
            assert!(queue.is_empty());
            assert_eq!(bufs.available(), 2);

            let value = bufs.try_cursor(B).expect("returned buffer");
            let pointer = value.as_ref().as_ptr();
            assert!(queue.try_enqueue(&mut token, value).is_ok());
            let value = bufs.try_cursor(A).expect("buffer fixture");
            let charge = value.extent::<true>();
            let (value, cause) = queue
                .try_enqueue(&mut token, value)
                .err()
                .map(|failure| failure.into_parts())
                .expect("full queue");
            assert_eq!(cause, LANE.capacity::<1, 4>(charge));
            assert_eq!(value.as_ref(), A);
            {
                let front = queue.take_front(&mut token).expect("original owner");
                assert_eq!(front.get().as_ref().as_ptr(), pointer);
                assert_eq!(front.into_inner().as_ref(), B);
            }
            assert!(queue.try_enqueue(&mut token, value).is_ok());
            assert_eq!(
                queue
                    .take_front(&mut token)
                    .expect("retried owner")
                    .into_inner()
                    .as_ref(),
                A,
            );
        });
        assert!(queue.is_empty());
    });
}
