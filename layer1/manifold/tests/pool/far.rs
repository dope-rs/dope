//! the frames of the peer: a head of four bytes, then bytes of an answer

/// kind, order, one word and the count of bytes
pub(super) const HEAD: usize = 4;

pub(super) const PART: u8 = b'+';
pub(super) const DONE: u8 = b'=';
pub(super) const FAIL: u8 = b'-';
pub(super) const AGAIN: u8 = b'?';
pub(super) const LOSE: u8 = b'~';
pub(super) const HELLO: u8 = b'h';
pub(super) const LATE: u8 = b'l';
pub(super) const LAST: u8 = b'e';
pub(super) const QUIT: u8 = b'q';
pub(super) const WANT: u8 = b'w';
pub(super) const BYE: u8 = b'b';
pub(super) const BAD: u8 = b'!';

fn frame(what: u8, number: u8, word: u8, bytes: &[u8]) -> Vec<u8> {
    let size = u8::try_from(bytes.len()).expect("a short one");
    [&[what, number, word, size], bytes].concat()
}

/// part of an answer
pub(super) fn part(number: u8, bytes: &[u8]) -> Vec<u8> {
    frame(PART, number, 0, bytes)
}

/// the end of an answer, with its reply
pub(super) fn done(number: u8, bytes: &[u8], reply: u8) -> Vec<u8> {
    frame(DONE, number, reply, bytes)
}

/// the order failed
pub(super) fn fail(number: u8) -> Vec<u8> {
    frame(FAIL, number, 0, b"")
}

/// the order failed and may be retried
pub(super) fn again(number: u8) -> Vec<u8> {
    frame(AGAIN, number, 0, b"")
}

/// the order failed with an unknown outcome
pub(super) fn lose(number: u8) -> Vec<u8> {
    frame(LOSE, number, 0, b"")
}

/// the lane is up
pub(super) fn hello() -> Vec<u8> {
    frame(HELLO, 0, 0, b"")
}

/// the lane is slow from here on
pub(super) fn late() -> Vec<u8> {
    frame(LATE, 0, 0, b"")
}

/// the lane takes no more questions
pub(super) fn last() -> Vec<u8> {
    frame(LAST, 0, 0, b"")
}

/// the lane asks to close
pub(super) fn quit() -> Vec<u8> {
    frame(QUIT, 0, 0, b"")
}

/// the lane asks this question itself, and keeps its lane for 7
pub(super) fn want(query: u8) -> Vec<u8> {
    frame(WANT, 0, query, b"")
}

/// the lane closes
pub(super) fn bye() -> Vec<u8> {
    frame(BYE, 0, 0, b"")
}

/// an invalid frame, which breaks the lane
pub(super) fn bad() -> Vec<u8> {
    frame(BAD, 0, 0, b"")
}
