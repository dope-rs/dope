use crate::{several, time};
use std::{pin, task};

/// answers from `from` if it can, else calls `fetch`
#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Near<S, K, M, F> {
    from: S,
    key: Option<K>,
    /// `from` was asked and has no answer
    is_far: bool,
    fetch: M,
    #[pin]
    far: Option<F>,
}

impl<S, K, M, F> Near<S, K, M, F>
where
    S: several::Hits<K>,
    M: Fn(S, K) -> F,
    F: crate::Op<Output = S::Out>,
{
    pub const fn new(from: S, key: K, fetch: M) -> Self {
        Self {
            from,
            key: Some(key),
            is_far: false,
            fetch,
            far: None,
        }
    }
}

impl<S, K, M, F> crate::Op for Near<S, K, M, F>
where
    S: several::Hits<K>,
    M: Fn(S, K) -> F,
    F: crate::Op<Output = S::Out>,
{
    const EAGER: bool = true;

    type Output = S::Out;

    fn first(&mut self, turn: &mut crate::Turn<'_>) -> Option<task::Poll<S::Out>> {
        let out = self.from.hit(self.key.as_ref()?, turn.now());
        self.is_far = out.is_none();
        out.map(task::Poll::Ready)
    }

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<S::Out> {
        let mut this = self.project();
        if let Some(key) = this.key.take() {
            if !*this.is_far
                && let Some(out) = this.from.hit(&key, turn.now())
            {
                return task::Poll::Ready(out);
            }
            this.far.set(Some((this.fetch)(*this.from, key)));
        }
        let Some(far) = this.far.as_pin_mut() else {
            use crate::sealed::held::over;
            over()
        };
        far.poll(turn)
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<S::Out> {
        match self.project().far.as_pin_mut() {
            Some(far) => far.late(turn),
            None => time::Late::Unsent,
        }
    }

    fn is_kept(&self) -> bool {
        self.far.as_ref().is_some_and(F::is_kept)
    }
}
