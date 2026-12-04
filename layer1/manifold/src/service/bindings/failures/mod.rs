pub mod end;
pub mod start;

pub struct Root;

#[repr(transparent)]
pub struct External<F>(pub F);

pub trait Source<N: ?Sized> {
    type Sink: ?Sized;

    fn get<'a>(&'a self, app: &'a N) -> &'a Self::Sink;
}

impl<N: ?Sized> Source<N> for Root {
    type Sink = N;

    fn get<'a>(&'a self, app: &'a N) -> &'a N {
        app
    }
}

impl<N: ?Sized, F> Source<N> for External<F> {
    type Sink = F;

    fn get<'a>(&'a self, _: &'a N) -> &'a F {
        &self.0
    }
}
