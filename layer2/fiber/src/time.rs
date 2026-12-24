use dope::timer;
use std::{error, fmt, pin, task};

pub fn sleep(span: impl Into<timer::Span>) -> Sleep {
    Sleep(Limit::span(span.into()))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Elapsed {
    /// it may still have taken effect
    pub sent: bool,
}

/// the state of an operation whose time has run out
pub enum Late<T> {
    /// it had no effect
    Unsent,
    /// it may have had an effect
    Sent,
    /// its own result
    Told(T),
}

impl<T> Late<T> {
    pub(crate) fn told(self) -> Result<T, Elapsed> {
        match self {
            Self::Told(value) => Ok(value),
            Self::Sent => Err(Elapsed { sent: true }),
            Self::Unsent => Err(Elapsed { sent: false }),
        }
    }

    pub(crate) fn mute<U>(self) -> Late<U> {
        match self {
            Self::Unsent => Late::Unsent,
            Self::Told(_) | Self::Sent => Late::Sent,
        }
    }

    pub(crate) fn failed<O>(self) -> Late<Result<O, T>> {
        match self {
            Self::Unsent => Late::Unsent,
            Self::Sent => Late::Sent,
            Self::Told(error) => Late::Told(Err(error)),
        }
    }
}

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the time is over")
    }
}

impl error::Error for Elapsed {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        if self.sent {
            use dope::Unsure;
            Some(&Unsure)
        } else {
            use dope::Away;
            Some(&Away)
        }
    }
}

/// a span from the first poll, or a fixed end
#[derive(Clone, Copy)]
pub(crate) enum Limit {
    Span(timer::Span),
    End(timer::Due),
}

impl Limit {
    pub(crate) fn span(span: timer::Span) -> Option<Self> {
        (span != timer::Span::NEVER).then_some(Self::Span(span))
    }

    pub(crate) fn end(end: timer::Due) -> Option<Self> {
        (!end.is_none()).then_some(Self::End(end))
    }

    /// if not, wakes the turn at its end
    pub(crate) fn is_over(&mut self, turn: &mut crate::Turn<'_>) -> bool {
        let end = match *self {
            Self::End(end) => end,
            Self::Span(span) => {
                let end = turn.after(span);
                *self = Self::End(end);
                end
            }
        };
        let is_over = end.is_past(turn.now());
        if !is_over {
            turn.by(end);
        }
        is_over
    }
}

#[must_use = "an operation does nothing unless it is awaited"]
pub struct Sleep(Option<Limit>);

impl Sleep {
    /// up to the `Due` of a `Deadline`, however long the work before it took
    ///
    /// ```
    /// use dope_fiber::time::{Deadline, Sleep, sleep};
    /// use std::time::Duration;
    ///
    /// #[dope_fiber::fiber]
    /// async fn paced() {
    ///     let next = Deadline::after(Duration::from_secs(3)).await;
    ///     sleep(Duration::from_secs(1)).await;
    ///     Sleep::until(next).await;
    /// }
    /// ```
    pub fn until(end: timer::Due) -> Self {
        Self(Limit::end(end))
    }
}

impl crate::Op for Sleep {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<()> {
        if let Some(limit) = &mut self.0
            && limit.is_over(turn)
        {
            return task::Poll::Ready(());
        }
        task::Poll::Pending
    }
}

/// the time at which this pass began, without a clock call
#[derive(Clone, Copy)]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Now;

impl crate::Op for Now {
    type Output = timer::Tick;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<timer::Tick> {
        task::Poll::Ready(turn.now())
    }
}

/// one end for several operations
///
/// ```
/// use dope_fiber::time::{Deadline, Elapsed};
/// use std::time::Duration;
///
/// #[dope_fiber::fiber]
/// async fn step() -> Result<(), Elapsed> {
///     Ok(())
/// }
///
/// #[dope_fiber::fiber]
/// async fn both() -> Result<(), Elapsed> {
///     let end = Deadline::after(Duration::from_secs(1)).await;
///     step().timeout_at(end).await?;
///     step().timeout_at(end).await
/// }
/// ```
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Deadline(timer::Span);

impl Deadline {
    pub fn after(span: impl Into<timer::Span>) -> Self {
        Self(span.into())
    }
}

impl crate::Op for Deadline {
    type Output = timer::Due;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<timer::Due> {
        task::Poll::Ready(turn.after(self.0))
    }
}

#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Timeout<F>(#[pin] pub(crate) F, pub(crate) Option<Limit>);

impl<T, E: From<Elapsed>, F: crate::Op<Output = Result<T, E>>> crate::Op for Timeout<F> {
    type Output = Result<T, E>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let mut this = self.project();
        if let task::Poll::Ready(value) = this.0.as_mut().poll(turn) {
            return task::Poll::Ready(value);
        }
        if let Some(limit) = this.1
            && limit.is_over(turn)
        {
            return task::Poll::Ready(match this.0.late(turn).told() {
                Ok(value) => value,
                Err(late) => Err(late.into()),
            });
        }
        task::Poll::Pending
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> Late<Self::Output> {
        self.project().0.late(turn)
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }
}
