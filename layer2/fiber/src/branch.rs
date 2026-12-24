use std::ops;

pub trait Branch<O> {
    type Value;
    fn branch(self) -> ops::ControlFlow<O, Self::Value>;
}

impl<T, E, R, F: From<E>> Branch<Result<R, F>> for Result<T, E> {
    type Value = T;

    fn branch(self) -> ops::ControlFlow<Result<R, F>, T> {
        match self {
            Ok(value) => ops::ControlFlow::Continue(value),
            Err(error) => ops::ControlFlow::Break(Err(F::from(error))),
        }
    }
}

impl<T, R> Branch<Option<R>> for Option<T> {
    type Value = T;

    fn branch(self) -> ops::ControlFlow<Option<R>, T> {
        self.map_or(ops::ControlFlow::Break(None), ops::ControlFlow::Continue)
    }
}
