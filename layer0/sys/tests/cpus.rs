use dope_sys::thread::affinity;

#[test]
fn first() {
    for count in [1, 63, 64, 65, 1024, 5000] {
        use std::num::NonZeroUsize;
        let all = NonZeroUsize::new(count).expect("count");
        let cpus = affinity::Cpus::<16>::new(affinity::Mask::first(all));
        assert!(cpus.map(u64::from).eq(0..count.min(1024) as u64), "{count}");
    }
}

#[test]
fn mask() {
    use libc::c_ulong;
    const WIDTH: usize = c_ulong::BITS as usize;
    let mut words = [0 as c_ulong; 1024 / WIDTH];
    words[0] = 1 | (1 << (WIDTH - 1));
    words[2] = 2;
    // SAFETY: a transparent view of the whole native array
    let mask = unsafe {
        use std::mem::transmute;
        transmute::<[c_ulong; 1024 / WIDTH], affinity::Mask>(words)
    };
    let mut cpus = affinity::Cpus::<3>::new(mask);
    assert_eq!(cpus.next().map(u64::from), Some(0));
    assert_eq!(
        cpus.next_back().map(u64::from),
        Some((2 * WIDTH + 1) as u64)
    );
    assert_eq!(cpus.len(), 1);
    assert_eq!(cpus.next_back().map(u64::from), Some((WIDTH - 1) as u64));
    assert_eq!(cpus.next(), None);
}
