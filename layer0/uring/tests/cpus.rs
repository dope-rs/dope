#[test]
fn cpus() {
    use dope_sys::thread::{Thread as _, affinity::Lookup};
    use libc::{CPU_SETSIZE, c_ulong};
    use o3::proof::outcome::{Dearth, Diverge};

    let mut cpus = native::Host::current().expect("available CPUs");
    let limit = u16::try_from(CPU_SETSIZE).expect("native CPU count");
    let mut ids = (0..limit).rev();
    let (id, highest) = loop {
        let id = ids.next().expect("at least one CPU");
        match cpus.lookup(id) {
            Ok(cpu) => break (id, cpu),
            Err(cause) => assert_eq!(cause, Lookup::Taken),
        }
    };
    assert_eq!(u64::from(highest), u64::from(id));
    assert_eq!(cpus.next_back(), Some(highest));
    assert_eq!(cpus.lookup(id), Err(Lookup::Taken));
    let width = u64::from(c_ulong::BITS);
    assert!(matches!(
        cpus.lookup(u16::MAX),
        Err(Lookup::Outside(Diverge::Above(Dearth { need: word, spare: cap })))
            if word == u64::from(u16::MAX) / width + 1 && u64::from(cap.get()) == u64::from(limit) / width
    ));
    let (mut low, mut high) = (None, highest);
    let mut front = true;
    for left in (1..=cpus.len()).rev() {
        assert_eq!(cpus.len(), left);
        assert_eq!(cpus.size_hint(), (left, Some(left)));
        let cpu = if front { cpus.next() } else { cpus.next_back() }.expect("remaining CPU");
        if let Some(prev) = low {
            assert!(prev < cpu);
        }
        assert!(cpu < high);
        if front {
            low = Some(cpu);
        } else {
            high = cpu;
        }
        front = !front;
    }
    assert_eq!(cpus.len(), 0);
    assert_eq!(cpus.size_hint(), (0, Some(0)));
    assert_eq!(cpus.next(), None);
    assert_eq!(cpus.next_back(), None);
    assert_eq!(cpus.next(), None);
}

/// a thread bound to a CPU has that one alone
#[test]
fn bound() {
    use std::thread::spawn;
    let bound = || {
        use dope_sys::thread::Thread as _;
        let mut cpus = native::Host::current().expect("CPUs");
        let cpu = cpus.next_back().expect("a CPU");
        native::Host::bind(cpu).expect("bound");
        native::Host::current().expect("its CPU").eq([cpu])
    };
    assert!(spawn(bound).join().expect("a thread"));
}
