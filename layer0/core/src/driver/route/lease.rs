use o3::base::cell::region;

use crate::driver::route;

type Path<B> = (<B as route::Identity>::Path, ());
type Key<'d, B, N = ()> = region::Seed<'d, Path<B>, N>;

pub struct Claim<'d, B: route::Identity> {
    _leaf: region::Token<region::Identity<'d, 0, (Path<B>, ())>>,
}

impl<'d, B: route::Identity> Claim<'d, B> {
    pub fn new(key: Key<'d, B>) -> (Self, Key<'d, B, ((),)>) {
        let (rest, leaf) = key.split();
        (Self { _leaf: leaf.token() }, rest)
    }
}

const _: () = assert!(size_of::<Claim<'_, route::KeyTag<0>>>() == 0);
