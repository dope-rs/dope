use crate::resource;
use dope::queue;
use dope_manifold::{chore, conn, desk, worker};
use dope_sys::ring;
use o3::proof;

/// a resource that runs on the ring of a worker
pub trait Mount<'d, N: worker::Nat, H, I = ()>: resource::Resource {
    type Place: proof::Primal;
    type Kinds: worker::Kinds<'d, N, Host = H>;

    fn mount<K: ring::raw::Kernel>(
        door: Self::Door<'d, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss>;
}

impl<N: worker::Nat, H, I> Mount<'_, N, H, I> for () {
    type Place = ();
    type Kinds = chore::Idle<H>;

    fn mount<K: ring::raw::Kernel>(
        (): (),
        (): &mut (),
        _: &mut queue::Ring<'_, K>,
        _: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        Ok(chore::Idle::NEW)
    }
}

impl<'d, A, B, N, H, I> Mount<'d, N, H, I> for (A, B)
where
    N: worker::Nat,
    A: Mount<'d, N, H, I>,
    B: Mount<'d, worker::After<N, A::Kinds>, H, resource::Next<I>>,
{
    type Place = (A::Place, B::Place);
    type Kinds = (A::Kinds, B::Kinds);

    fn mount<K: ring::raw::Kernel>(
        (door, other): Self::Door<'d, I>,
        (one, two): &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        Ok((
            A::mount(door, one, ring, host)?,
            B::mount(other, two, ring, host)?,
        ))
    }
}

impl<'d, R, L, N, H, I> Mount<'d, N, H, I> for R
where
    R: resource::Remote<Link<'d, H, I> = L>,
    L: conn::Kind<
            'd,
            Door = desk::Dial<'d, R::Pool, I>,
            Protocol: desk::Carry<'d, R::Pool, Host = H>,
        >,
    N: worker::Nat + 'd,
    H: desk::Lend<'d, R::Pool, I>,
{
    type Place = conn::Bed<'d, L, N>;
    type Kinds = conn::Conns<'d, L, N>;

    fn mount<K: ring::raw::Kernel>(
        lanes: resource::Lanes<'d, R::Pool, I>,
        place: &'d mut Self::Place,
        ring: &mut queue::Ring<'d, K>,
        host: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        lanes.mount(place, ring, host)
    }
}
