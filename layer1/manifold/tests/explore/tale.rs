use crate::search;
use dope::timer;
use dope_test::play;
use std::{cell, rc};

/// the played kernel, and the effects of the last step of a path, in order
#[derive(Clone)]
pub(super) struct Tale {
    pub(super) net: play::Net,
    lines: rc::Rc<cell::RefCell<Option<Vec<String>>>>,
    /// prints each pass, for a path that failed
    pub(super) is_loud: bool,
}

/// a path to walk
pub(super) struct Way<'a> {
    pub(super) steps: &'a [search::Event],
    pub(super) finish: bool,
    pub(super) tale: Tale,
}

/// one number for many lines
#[derive(Clone, Copy)]
pub(super) struct Sum(pub(super) u64);

impl Tale {
    pub(super) fn new(is_loud: bool) -> Self {
        let net = play::Net::new();
        if is_loud {
            net.watch();
        }
        Self {
            net,
            lines: rc::Rc::default(),
            is_loud,
        }
    }

    fn begin(&self) {
        self.net.watch();
        *self.lines.borrow_mut() = Some(Vec::new());
    }

    pub(super) fn is_told(&self) -> bool {
        self.is_loud || self.lines.borrow().is_some()
    }

    /// after a pass: its requests to the kernel, how long the worker may sleep, and the rows
    pub(super) fn pass(&self, until: &str, rows: impl IntoIterator<Item = String>) {
        let mut text = self.net.trace();
        text.push(format!("sleeps {until}"));
        text.extend(rows);
        if self.is_loud {
            eprintln!("  {}", text.join("\n  "));
        }
        if let Some(lines) = &mut *self.lines.borrow_mut() {
            lines.extend(text);
        }
    }

    pub(super) fn take(&self) -> Vec<String> {
        self.lines.take().unwrap_or_default()
    }
}

impl Drop for Tale {
    /// the pass in which a story falls
    fn drop(&mut self) {
        use std::thread::panicking;
        if self.is_loud && panicking() {
            for line in self.net.trace() {
                eprintln!("  {line}");
            }
        }
    }
}

/// the time left, in milliseconds
pub(super) fn due(due: timer::Due, now: timer::Tick) -> String {
    use dope::timer::Span;
    match due.rest(now) {
        Span::NEVER => "never".into(),
        rest => rest.get().to_string(),
    }
}

impl Way<'_> {
    /// the next step; only the last one is recorded, since shorter paths cover the others
    pub(super) fn next(&mut self) -> Option<search::Event> {
        let (&event, rest) = self.steps.split_first()?;
        self.steps = rest;
        if self.tale.is_loud {
            eprintln!("{event:?}");
        }
        if !event.is_choice() && rest.iter().all(search::Event::is_choice) && !self.finish {
            self.tale.begin();
        }
        Some(event)
    }
}

impl Sum {
    pub(super) const NEW: Self = Self(0xcbf2_9ce4_8422_2325);

    pub(super) fn add(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0 ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3);
        }
    }

    pub(super) fn line(&mut self, line: &str) {
        self.add(line.as_bytes());
        self.add(b"\n");
    }
}

/// a limit by its kind, without its age
pub(super) fn kind(ms: u32) -> String {
    match ms {
        0 => "past".into(),
        1..=100 => "pause".into(),
        101..=1000 => "dial".into(),
        _ => format!("~{}", (ms + 50_000) / 100_000),
    }
}

/// a line without ages and without the count of turns
pub(super) fn plain(line: &str) -> String {
    if line.starts_with("turns") {
        return String::new();
    }
    let words = line.split(' ').scan("", |before, word| {
        let time = matches!(*before, "sleeps" | "due").then(|| word.parse());
        *before = word;
        Some(match time {
            Some(Ok(ms)) => kind(ms),
            _ if word.starts_with("Some(") && word != "Some(0)" => "Some(1)".into(),
            _ => word.to_string(),
        })
    });
    words.collect::<Vec<_>>().join(" ")
}

/// a path with its open choices made: first by `picks`, then whole sends and no early input
pub(super) fn fill<const D: bool, const B: bool, const F: bool, const S: bool>(
    game: &search::Game,
    steps: &[search::Event],
    picks: &[search::Event],
) -> Vec<search::Event> {
    let mut store = search::store(game);
    let mut picks = picks.iter().copied();
    let mut path = Vec::new();
    for &step in steps {
        path.push(step);
        loop {
            use crate::lent::Move;
            let next = search::play::<D, B, F, S>(&mut store, game, &path, false).next;
            if !next.first().is_some_and(search::Event::is_choice) {
                break;
            }
            let rank = |choice: &search::Event| match choice {
                search::Event::Lent(_, Move::Take(count)) => 1 + *count,
                search::Event::Lent(_, Move::Here(0) | Move::Beside(0)) => 1,
                _ => 0,
            };
            let best = next.into_iter().max_by_key(rank);
            path.push(picks.next().or(best).expect("a choice"));
        }
    }
    path
}

/// each step of a path with its effects; then plays the path to its end
pub(super) fn tell<const D: bool, const B: bool, const F: bool, const S: bool>(
    game: &search::Game,
    path: &[search::Event],
) -> Vec<String> {
    let mut store = search::store(game);
    let mut all = Vec::new();
    let mut begin = 0;
    for end in 1..=path.len() {
        if path.get(end).is_some_and(search::Event::is_choice) {
            continue;
        }
        use crate::search::Told;
        let Told { next, lines, .. } =
            search::play::<D, B, F, S>(&mut store, game, &path[..end], false);
        assert!(
            !next.first().is_some_and(search::Event::is_choice),
            "open: {next:?}"
        );
        all.push(format!("{:?}", &path[begin..end]));
        let empty = ["go", "after [] line []"];
        let lines = lines.iter().filter(|line| !empty.contains(&line.as_str()));
        all.extend(lines.map(|line| format!("  {line}")));
        begin = end;
    }
    search::play::<D, B, F, S>(&mut store, game, path, true);
    all
}
