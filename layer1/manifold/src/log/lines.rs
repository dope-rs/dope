use dope_sys::{fd, kernel, thread};
use o3::proof::decimal;
use std::{cell, fmt, ops};

const LINE: usize = 4096;
const MOST: usize = 65536;
const CUT: &[u8] = b"...";
const EPOCH: [u8; 20] = *b"1970-01-01T00:00:00.";

thread_local! {
    static LINES: cell::Cell<Option<Box<Lines>>> = const { cell::Cell::new(None) };
    static LEFT: cell::Cell<Option<bool>> = const { cell::Cell::new(None) };
}

pub(super) struct Lines {
    bytes: Vec<u8>,
    lost: u32,
    second: u64,
    date: [u8; 20],
    is_file: bool,
}

struct Text<'a> {
    bytes: &'a mut Vec<u8>,
    end: usize,
}

pub(super) fn say(level: &str, text: fmt::Arguments<'_>, now: bool) {
    add(|lines| lines.line(level, text), now, LINE);
}

pub(super) fn add(write: impl FnOnce(&mut Lines), now: bool, size: usize) {
    let Ok(lines) = LINES.try_with(cell::Cell::take) else {
        return;
    };
    let mut lines = lines.unwrap_or_else(Lines::new);
    let now = now || LEFT.get().is_none() || thread::Worker::current().is_none();
    if now && lines.lost != 0 {
        lines.send();
    }
    if lines.lost != 0 || lines.bytes.len() + size > MOST {
        lines.lost = lines.lost.saturating_add(1);
    } else {
        write(&mut lines);
    }
    if let Some(mut inner) = LINES.take() {
        lines.bytes.append(&mut inner.bytes);
        lines.lost = lines.lost.saturating_add(inner.lost);
        inner.lost = 0;
    }
    if now {
        lines.send();
    }
    back(lines);
}

pub(super) fn flush() -> ops::ControlFlow<()> {
    if LEFT.get() == Some(false) {
        return ops::ControlFlow::Break(());
    }
    rest()
}

#[inline(never)]
fn rest() -> ops::ControlFlow<()> {
    LEFT.set(Some(false));
    if let Some(mut lines) = LINES.take() {
        lines.send();
        back(lines);
    }
    if LEFT.get() == Some(false) {
        ops::ControlFlow::Break(())
    } else {
        ops::ControlFlow::Continue(())
    }
}

fn back(lines: Box<Lines>) {
    if LEFT.get().is_some() {
        LEFT.set(Some(!lines.bytes.is_empty() || lines.lost != 0));
    }
    LINES.set(Some(lines));
}

impl Lines {
    fn new() -> Box<Self> {
        use dope_sys::file::{Facts, Kind};
        use std::os::fd::AsFd as _;
        let output = Facts::read(fd::Output::Stderr.as_fd());
        Box::new(Self {
            bytes: Vec::new(),
            lost: 0,
            second: 0,
            date: EPOCH,
            is_file: output.is_ok_and(|output| output.kind == Kind::File),
        })
    }

    fn count(&mut self) {
        match self.lost {
            1 => self.line(" WARN", format_args!("1 line lost")),
            lost => self.line(" WARN", format_args!("{lost} lines lost")),
        }
        match self.offer(&self.bytes) {
            Ok(0) | Err(_) => self.bytes.clear(),
            Ok(count) => {
                self.lost = 0;
                self.bytes.drain(..count);
            }
        }
    }

    pub(super) fn copy(&mut self, bytes: &[u8]) {
        self.bytes.extend(bytes);
        if !bytes.ends_with(b"\n") {
            self.bytes.push(b'\n');
        }
    }

    fn line(&mut self, level: &str, text: fmt::Arguments<'_>) {
        use std::fmt::Write as _;
        let end = self.bytes.len() + LINE - CUT.len() - 1;
        self.time();
        self.head(level);
        let mut out = Text {
            bytes: &mut self.bytes,
            end,
        };
        if out.write_fmt(text).is_err() {
            self.bytes.extend(CUT);
        }
        self.bytes.push(b'\n');
    }

    /// the level and the worker
    fn head(&mut self, level: &str) {
        self.bytes.push(b' ');
        self.bytes.extend(level.as_bytes());
        match thread::Worker::current() {
            Some(thread::Worker(at)) => {
                use std::io::Write as _;
                let _ = write!(self.bytes, " [{at}] ");
            }
            None => self.bytes.extend(b" [main] "),
        }
    }

    fn time(&mut self) {
        use dope_sys::System;
        let ms = System::now().to_millis().get();
        if self.second != ms / 1000 {
            self.second = ms / 1000;
            self.date = date(self.second);
        }
        let ms = (ms % 1000) as usize;
        let [[_, a], [b, c]] = [ms / 100, ms % 100].map(|n| decimal::Printer::<u8>::PAIRS[n]);
        self.bytes.extend(&self.date);
        self.bytes.extend([a, b, c, b'Z']);
    }

    fn send(&mut self) {
        let mut from = 0;
        while from < self.bytes.len() {
            use libc::PIPE_BUF;
            let mut part = &self.bytes[from..];
            if part.len() > PIPE_BUF {
                part = &part[..PIPE_BUF];
                if let Some(at) = part.iter().rposition(|&byte| byte == b'\n') {
                    part = &part[..=at];
                }
            }
            let size = part.len();
            match self.offer(part) {
                Ok(count) if count == size => from += count,
                Ok(count) => {
                    from += count;
                    break;
                }
                Err(_gone) => {
                    let left = self.bytes[from..].iter().filter(|&&byte| byte == b'\n');
                    self.lost = self.lost.saturating_add(left.count() as u32);
                    from = self.bytes.len();
                }
            }
        }
        self.bytes.drain(..from);
        if self.lost != 0 && self.bytes.is_empty() {
            self.count();
        }
    }

    fn offer(&self, bytes: &[u8]) -> Result<usize, kernel::Error> {
        use dope::native::Host;
        use dope_sys::fd::{Offer as _, Print, Transfer};
        if !self.is_file {
            return Host::offer(fd::Output::Stderr, bytes);
        }
        match fd::Output::Stderr.write(bytes) {
            Ok(()) => Ok(bytes.len()),
            Err(Print::Native(Transfer::Failed(cause) | Transfer::Pending(cause))) => Err(cause),
            Err(_) => Ok(0),
        }
    }
}

impl Drop for Lines {
    fn drop(&mut self) {
        self.send();
    }
}

impl fmt::Write for Text<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        let mut rest = text;
        while let Some(at) = control(rest) {
            self.put(&rest[..at])?;
            for byte in rest.as_bytes()[at].escape_ascii() {
                if self.bytes.len() == self.end {
                    return Err(fmt::Error);
                }
                self.bytes.push(byte);
            }
            rest = &rest[at + 1..];
        }
        self.put(rest)
    }
}

/// where the first control letter stands
fn control(text: &str) -> Option<usize> {
    use o3::data::bytes::scan::Class;
    const PLAIN: u128 = !(u32::MAX as u128 | 1 << 127);
    let at = Class::<PLAIN, false>::cut(text.as_bytes()).0.len();
    (at != text.len()).then_some(at)
}

impl Text<'_> {
    fn put(&mut self, text: &str) -> fmt::Result {
        let room = self.end - self.bytes.len();
        if text.len() <= room {
            self.bytes.extend(text.as_bytes());
            return Ok(());
        }
        let end = text.floor_char_boundary(room);
        self.bytes.extend(&text.as_bytes()[..end]);
        Err(fmt::Error)
    }
}

fn date(second: u64) -> [u8; 20] {
    use o3::data::Date;
    let mut text = EPOCH;
    let (year, month, day) = Date((second / 86_400) as i32).split();
    if !(1970..10_000).contains(&year) {
        return text;
    }
    let second = second % 86_400;
    let date = [year / 100, year % 100].map(|n| n as u8);
    let time = [second / 3600, second / 60 % 60, second % 60].map(|n| n as u8);
    let parts = [0, 2, 5, 8, 11, 14, 17].into_iter().zip(
        date.into_iter()
            .chain([month.get().get(), day.get().get()])
            .chain(time),
    );
    for (at, n) in parts {
        text[at..at + 2].copy_from_slice(&decimal::Printer::<u8>::PAIRS[usize::from(n)]);
    }
    text
}
