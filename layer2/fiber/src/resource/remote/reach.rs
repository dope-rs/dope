use crate::resource;
use dope_manifold::io::layer;

/// a pool and who makes the TLS of its connections: `R` alone, or [`resource::Over`]
pub trait Reach: Copy + 'static {
    type Pool: resource::Remote;
    type Tls: layer::Client;

    fn new(pool: Self::Pool) -> Self;
}

impl<R: resource::Remote> Reach for R {
    type Pool = R;
    type Tls = ();

    fn new(pool: R) -> Self {
        pool
    }
}

impl<R: resource::Remote, T: layer::Client> Reach for resource::Over<R, T> {
    type Pool = R;
    type Tls = T;

    fn new(pool: R) -> Self {
        Self::new(pool)
    }
}
