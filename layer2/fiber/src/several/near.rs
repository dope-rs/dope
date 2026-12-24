use crate::{several, time};
use std::{pin, task};

/// answers from `from` if it can, else calls `fetch`
#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Near<S, K, M, F> {
    from: S,
    fetch: M,
    #[pin]
    way: Way<K, F>,
}

#[pin_project::pin_project(project = Seen)]
enum Way<K, F> {
    /// and whether `from` was asked and has no answer
    Key(Option<K>, bool),
    Far(#[pin] F),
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
            fetch,
            way: Way::Key(Some(key), false),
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
        let Way::Key(Some(key), is_far) = &mut self.way else {
            return None;
        };
        let out = self.from.hit(key, turn.now());
        *is_far = out.is_none();
        out.map(task::Poll::Ready)
    }

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<S::Out> {
        use crate::sealed::held::over;
        let mut this = self.project();
        if let Seen::Key(key, is_far) = this.way.as_mut().project() {
            let Some(key) = key.take() else { over() };
            if !*is_far && let Some(out) = this.from.hit(&key, turn.now()) {
                return task::Poll::Ready(out);
            }
            this.way.set(Way::Far((this.fetch)(*this.from, key)));
        }
        let Seen::Far(far) = this.way.project() else {
            over()
        };
        far.poll(turn)
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<S::Out> {
        match self.project().way.project() {
            Seen::Far(far) => far.late(turn),
            Seen::Key(..) => time::Late::Unsent,
        }
    }

    fn is_kept(&self) -> bool {
        matches!(&self.way, Way::Far(far) if far.is_kept())
    }
}
