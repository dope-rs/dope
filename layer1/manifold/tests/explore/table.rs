//! the walks by name, each with its count of states and a digest of all effects
use std::fmt;

const TABLE: &str = include_str!("table.txt");

/// the names of the flags that are set
pub(super) fn flags(f: &mut fmt::Formatter<'_>, flags: &[(bool, &str)]) -> fmt::Result {
    let mut words = flags.iter().filter(|flag| flag.0);
    words.try_for_each(|(_, word)| write!(f, " {word}"))
}

/// the line of a walk that is not in the table
pub(super) fn moved(line: String) -> Option<String> {
    (!TABLE.lines().any(|known| known == line)).then_some(line)
}

/// runs all walks, and lists those that differ from the table
pub(super) fn all(moved: impl IntoIterator<Item = Option<String>>) {
    let moved: Vec<_> = moved.into_iter().flatten().collect();
    assert!(moved.is_empty(), "not in the table:\n{}", moved.join("\n"));
}
