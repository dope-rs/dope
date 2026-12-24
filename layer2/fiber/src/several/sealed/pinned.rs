use std::pin;

pub(in crate::several) fn pick<T, const N: usize>(
    rows: pin::Pin<&mut [T; N]>,
    at: usize,
) -> Option<pin::Pin<&mut T>> {
    if at >= N {
        return None;
    }
    // SAFETY: at < N, nothing moves, and only this element is lent, the others may hold loans into themselves
    unsafe {
        let first = (&raw mut *rows.get_unchecked_mut()).cast::<T>();
        Some(pin::Pin::new_unchecked(&mut *first.add(at)))
    }
}
