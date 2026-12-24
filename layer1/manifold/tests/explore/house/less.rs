//! the fewest moves of a way that still falls as it did
use crate::house;

pub(super) fn less(game: house::Game, mut path: Vec<house::Move>) -> Vec<house::Move> {
    let fall = fall(game, &path);
    let mut size = path.len().div_ceil(2);
    while size != 0 {
        let mut at = 0;
        while at < path.len() {
            let mut short = path.clone();
            short.drain(at..path.len().min(at + size));
            if self::fall(game, &short) == fall {
                path = short;
            } else {
                at += size;
            }
        }
        size /= 2;
    }
    path
}

/// how a way falls
fn fall(game: house::Game, path: &[house::Move]) -> Option<String> {
    use crate::house::{replay, store};
    use std::panic::catch_unwind;
    let error = catch_unwind(|| replay(&mut store(game), game, path, false)).err()?;
    let text = error.downcast_ref::<&str>().map(ToString::to_string);
    let text = text.or_else(|| error.downcast_ref::<String>().cloned());
    Some(text.unwrap_or_default())
}
