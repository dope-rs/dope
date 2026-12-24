#[test]
fn share() {
    use dope_runtime::Share;
    assert_eq!(Share::SINGLE.of(7), 0..7);
    for workers in 1..=4 {
        use dope_runtime::Process;
        use std::num::NonZeroUsize;
        let count = NonZeroUsize::new(workers);
        let process = Process::current(count).expect("CPUs");
        let count = process.count();
        for total in [0, 1, 3, 4, 5, 1000, usize::MAX] {
            let mut end = 0;
            let mut widths = Vec::new();
            for (at, share) in Share::all(count).enumerate() {
                let part = share.of(total);
                assert_eq!(part.start, end);
                end = part.end;
                widths.push(part.len());
                assert_eq!(<(usize, NonZeroUsize)>::from(share), (at, count));
            }
            assert_eq!((end, widths.len()), (total, workers));
            assert!(widths.is_sorted_by(|a, b| a >= b));
            assert!(widths[0] - widths[workers - 1] <= 1);
        }
    }
}
