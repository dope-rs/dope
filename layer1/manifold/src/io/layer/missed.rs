use crate::{io::layer, log};
use dope::timer;
use dope_sys::socket::addr;

/// guests who did not get in: a line at once, the next a minute later with all of them since
///
/// ```
/// use dope::timer::Tick;
/// use dope_manifold::{io::layer::{Missed, Why}, log::Stderr};
///
/// let mut missed = Missed::new("TLS");
/// let why = Why::Fault("the peer does not speak TLS here".into());
/// missed.add::<Stderr>(None, why, Tick::now());
/// ```
#[derive(Debug)]
pub struct Missed {
    name: &'static str,
    count: u32,
    /// the last one with a reason, else the last
    last: Option<(Option<addr::Internet>, layer::Why)>,
    /// nothing is said before that
    quiet: timer::Due,
}

impl Missed {
    const QUIET: timer::Span = timer::Span::ms(60_000);

    /// `name`: what its guests speak
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            count: 0,
            last: None,
            quiet: timer::Due::PAST,
        }
    }

    /// one more; `from`: `None` over a Unix socket
    #[cold]
    pub fn add<L: log::Log>(
        &mut self,
        from: Option<addr::Internet>,
        why: layer::Why,
        now: timer::Tick,
    ) {
        use std::{
            fmt::{Display, from_fn},
            mem::take,
        };
        self.count = self.count.saturating_add(1);
        let last = match self.last.take() {
            Some(last) if why == layer::Why::Late && last.1 != layer::Why::Late => last,
            _ => (from, why),
        };
        if !self.quiet.is_past(now) {
            self.last = Some(last);
            return;
        }
        self.quiet = now.after(Self::QUIET);
        let (name, count) = (self.name, take(&mut self.count));
        let (from, why) = last;
        let from = from_fn(|f| match from {
            Some(from) => Display::fmt(&from.into_std().ip().to_canonical(), f),
            None => f.write_str("this host"),
        });
        if count == 1 {
            L::warn(format_args!(
                "{name}: a guest did not get in, from {from}: {why}"
            ));
        } else {
            L::warn(format_args!(
                "{name}: {count} more guests did not get in, the last from {from}: {why}"
            ));
        }
    }
}
