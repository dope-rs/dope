use dope_sys::ring;

/// the files that say how much memory is left
pub(super) fn system() -> Result<(), ring::Refuse> {
    use std::{fs::read, path::Path};
    if !Path::new("/proc/meminfo").exists() {
        let why = "/proc/meminfo is needed: /proc is not mounted, or ProcSubset=pid hides it";
        return Err(ring::Refuse::Bare(why));
    }
    // a kernel without cgroups has no such file and no limits
    let groups = read("/proc/self/cgroup").unwrap_or_default();
    let is_old = groups.split(|byte| *byte == b'\n').any(|line| {
        let names = line.split(|byte| *byte == b':').nth(1).unwrap_or_default();
        let mut names = names.split(|byte| *byte == b',');
        names.any(|name| name == b"memory")
    });
    if is_old {
        let why = "cgroup v1 limits the memory of this process, v2 is needed";
        return Err(ring::Refuse::Bare(why));
    }
    Ok(())
}

/// asks for a multishot receive with a byte limit: a kernel that knows it answers that the file is bad
pub(super) fn known<K: ring::raw::Kernel>(
    port: &mut ring::raw::Port<K>,
) -> Result<(), ring::Refuse> {
    use dope_sys::ring::raw::{Entry, MANY, RECV, SELECT, Until};
    use libc::EBADF;
    let entry = Entry {
        flags: SELECT,
        priority: MANY,
        index: 1,
        ..Entry::new(RECV, -1)
    };
    // SAFETY: the queue is empty and the entry names no memory
    unsafe { port.entries().push(entry) };
    port.enter(Until::Event);
    let answer = port.batch(0).front().map(|head| head.take().0.value);
    // the polling thread frees the place of an entry after its return
    while !port.is_told() {
        port.enter(Until::Commit);
    }
    if answer == Some(-EBADF) {
        Ok(())
    } else {
        Err(ring::Refuse::Old)
    }
}
