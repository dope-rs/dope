use crate::{sealed::number, time};
use std::{pin, task};

/// awaited in a `#[fiber]`, not in a plain `async fn`
///
/// ```compile_fail,E0277
/// async fn plain() -> u32 {
///     dope_fiber::Fiber::new(async |_| 1).await
/// }
/// ```
#[pin_project::pin_project]
#[must_use = "a fiber does nothing unless it is awaited"]
pub struct Fiber<B> {
    id: number::Number,
    #[pin]
    body: B,
}

impl Fiber<()> {
    pub fn new<T, F>(body: F) -> Fiber<impl Future<Output = T>>
    where
        F: AsyncFnOnce(&mut crate::Frame) -> T,
    {
        let id = number::Number::next();
        Fiber {
            id,
            body: body(id.frame()),
        }
    }
}

impl<B: Future> crate::Op for Fiber<B> {
    type Output = B::Output;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        use crate::sealed::held::Held;
        let this = self.project();
        Held::run(this.body, *this.id, turn)
    }

    fn late(self: pin::Pin<&mut Self>, _: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        time::Late::Sent
    }

    fn is_kept(&self) -> bool {
        true
    }
}
