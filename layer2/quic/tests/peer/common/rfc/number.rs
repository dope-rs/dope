/// writes a varint in `size` bytes (RFC 9000, 16)
pub(crate) fn wide(out: &mut Vec<u8>, value: u64, size: usize) {
    let word = value | u64::from(size.trailing_zeros()) << (8 * size - 2);
    out.extend_from_slice(&word.to_be_bytes()[8 - size..]);
}

const fn least(value: u64) -> usize {
    match value {
        ..0x40 => 1,
        0x40..0x4000 => 2,
        0x4000..0x4000_0000 => 4,
        _ => 8,
    }
}

/// writes a varint in its shortest form
pub(crate) fn put(out: &mut Vec<u8>, value: u64) {
    wide(out, value, least(value));
}

/// writes bytes with a length prefix
pub(crate) fn block(out: &mut Vec<u8>, bytes: &[u8]) {
    put(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

pub(crate) fn take<'a>(input: &mut &'a [u8], count: usize) -> &'a [u8] {
    input.split_off(..count).expect("cut short")
}

/// reads a varint, returns value and size
pub(crate) fn number(input: &mut &[u8]) -> (u64, usize) {
    let size = 1 << (input.first().expect("a number") >> 6);
    let bytes = take(input, size);
    let word = bytes
        .iter()
        .fold(0, |all, byte| all << 8 | u64::from(*byte));
    (word & (u64::MAX >> (66 - 8 * size)), size)
}

/// reads a varint that must be in its shortest form
pub(crate) fn short(input: &mut &[u8]) -> u64 {
    let (value, size) = number(input);
    assert_eq!(size, least(value), "{value} in too many bytes");
    value
}

/// reads length-prefixed bytes; the prefix may take two bytes
pub(crate) fn part<'a>(input: &mut &'a [u8]) -> &'a [u8] {
    let (count, size) = number(input);
    assert!(size <= least(count).max(2), "{count} in {size} bytes");
    take(input, count as usize)
}
