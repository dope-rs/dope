use dope::timer;

#[derive(Clone, Copy, Debug)]
pub struct Retry {
    pub(super) base: timer::Span,
    pub(super) cap: timer::Span,
    pub(crate) limit: timer::Span,
}

impl Retry {
    /// `cap` is at least one second
    ///
    /// ```compile_fail,E0080
    /// use dope::timer::Span;
    /// use dope_manifold::desk::Retry;
    ///
    /// const RETRY: Retry = Retry::new(Span::ms(200), Span::ms(999));
    /// ```
    pub const fn new(base: timer::Span, cap: timer::Span) -> Self {
        assert!(base.get() > 0 && base.get() <= cap.get() && cap.get() >= 1_000);
        Self {
            base,
            cap,
            limit: cap,
        }
    }

    pub const fn within(self, limit: timer::Span) -> Self {
        Self { limit, ..self }
    }

    pub fn is_healed(self, begun: timer::Tick, now: timer::Tick) -> bool {
        now.since(begun) >= self.cap
    }
}
