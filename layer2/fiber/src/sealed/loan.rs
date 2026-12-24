use dope_manifold::{desk, io};
use std::ptr;

pub(crate) fn show<'l, U: desk::Pool>(
    busy: &mut desk::Busy<'_, '_, '_, U>,
    count: Option<usize>,
    _: crate::Loan<'l>,
) -> &'l [u8] {
    let bytes = ptr::NonNull::from(match count {
        Some(n) => busy.take(n),
        None => busy.bytes(),
    });
    // SAFETY: shown bytes in place until this turn ends and whoever holds `'l` dropped in this poll
    unsafe { bytes.as_ref() }
}

pub(crate) fn take<'l>(
    input: &mut io::Input<'_>,
    count: usize,
    _: crate::Loan<'l>,
) -> Option<&'l mut [u8]> {
    let mut bytes = ptr::NonNull::from(input.take(count)?);
    // SAFETY: taken bytes in place until this turn ends and whoever holds `'l` dropped in this poll
    Some(unsafe { bytes.as_mut() })
}
