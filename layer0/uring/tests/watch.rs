use dope_sys::file::watch;
use std::{fs, os::fd::AsFd as _, path};

/// the changes in order: a name with its folder, `!` for the marked one itself, `?` for an overflow
fn told(watch: &native::Watch) -> Vec<(Option<watch::Mark>, String)> {
    use std::mem::MaybeUninit;
    let mut found = Vec::new();
    let mut room = [MaybeUninit::uninit(); 4096];
    while let Some(changes) = watch.read(&mut room).expect("read") {
        use dope_sys::file::watch::Change;
        found.extend(changes.map(|change| match change {
            Change::Name(mark, name) => (Some(mark), String::from_utf8_lossy(name).into_owned()),
            Change::Own(mark) => (Some(mark), "!".into()),
            Change::Lost => (None, "?".into()),
        }));
    }
    found.dedup();
    found
}

fn root(tag: &str) -> path::PathBuf {
    use std::process::id;
    let at = path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{tag}-{}", id()));
    fs::create_dir(&at).expect("private watch directory");
    at
}

fn enter(watch: &native::Watch, at: &path::Path) -> watch::Mark {
    let dir = fs::File::open(at).expect("open");
    let mark = watch.mark(dir.as_fd(), dope_sys::file::watch::Kind::Dir);
    mark.expect("watch")
}

/// one watcher for three directories, and silence from one that was left
#[test]
fn many() {
    let root = root("many");
    let [one, two] = ["one", "two"].map(|name| root.join(name));
    for at in [&one, &two] {
        fs::create_dir(at).expect("folder");
    }
    let watch = native::Watch::new().expect("watcher");
    let [top, first, second] = [&root, &one, &two].map(|at| enter(&watch, at));
    assert!(top != first && first != second);
    assert_eq!(
        enter(&watch, &root.join("one/../two")),
        second,
        "one folder, one number"
    );
    assert!(told(&watch).is_empty());
    let long = "n".repeat(200);
    fs::rename(&one, root.join(&long)).expect("a folder with another name");
    fs::write(root.join(&long).join("x"), b"x").expect("write in it");
    fs::write(two.join("y"), b"y").expect("write beside it");
    let seen = told(&watch);
    let names = |dir| {
        let of = seen.iter().filter(move |(from, _)| *from == Some(dir));
        of.map(|(_, name)| name.as_str()).collect::<Vec<_>>()
    };
    assert_eq!(names(top), ["one", &long], "the folder above tells of it");
    assert_eq!((names(first), names(second)), (vec!["x"], vec!["y"]));
    watch.leave(first);
    assert_eq!(told(&watch), [(Some(first), "!".into())]);
    fs::write(root.join(&long).join("z"), b"z").expect("write where nobody listens");
    assert!(told(&watch).is_empty());
    let again = enter(&watch, &root.join(&long));
    assert!(again != first, "no number comes twice");
    fs::remove_dir_all(&two).expect("remove");
    let seen = told(&watch);
    assert!(
        seen.contains(&(Some(second), "!".into())) && seen.contains(&(Some(top), "two".into()))
    );
    watch.leave(second);
    fs::remove_dir_all(root).expect("remove");
}

#[test]
fn lost() {
    use std::{fs::read_to_string, os::unix::fs::PermissionsExt as _};
    let root = root("lost");
    let pair = ["a", "b"].map(|name| root.join(name));
    for at in &pair {
        fs::write(at, b"").expect("write");
    }
    let watch = native::Watch::new().expect("watcher");
    enter(&watch, &root);
    let most = read_to_string("/proc/sys/fs/inotify/max_queued_events").expect("limit");
    for turn in 0..=most.trim().parse::<u32>().expect("number") / 2 {
        for at in &pair {
            use std::fs::{Permissions, set_permissions};
            let mode = Permissions::from_mode(0o600 | (turn % 2));
            set_permissions(at, mode).expect("mode");
        }
    }
    let seen = told(&watch);
    fs::remove_dir_all(root).expect("remove overflow directory");
    assert_eq!(seen.last(), Some(&(None, "?".into())));
}

#[test]
fn refuses() {
    use dope_sys::file;
    use libc::ENOTDIR;
    use std::io;
    let watch = native::Watch::new().expect("watcher");
    let ask = |at| {
        let file = fs::File::open(at).expect("open");
        let mark = watch.mark(file.as_fd(), dope_sys::file::watch::Kind::Dir);
        mark.err()
    };
    let cause = io::Error::from_raw_os_error(ENOTDIR);
    assert_eq!(
        ask("Cargo.toml"),
        Some(file::watch::Error::Kind(cause.into()))
    );
    // the number of proc in linux/magic.h
    assert_eq!(ask("/proc/self"), Some(file::watch::Error::Foreign(0x9fa0)));
}

/// a folder tells of names, a file of itself: once, and through whatever name it is written to
#[test]
fn marks() {
    use std::{fs::hard_link, io::Write as _};
    let (root, away) = (root("marks"), root("away"));
    let [own, other] = ["own", "other"].map(|name| root.join(name));
    for at in [&own, &other] {
        fs::write(at, b"text").expect("write");
    }
    let watch = native::Watch::new().expect("watcher");
    let mark = |at: &path::Path, kind| {
        let file = fs::File::open(at).expect("open");
        watch.mark(file.as_fd(), kind).expect("mark")
    };
    let top = mark(&root, dope_sys::file::watch::Kind::Dir);
    let mut last = mark(&own, dope_sys::file::watch::Kind::File);
    assert_eq!(
        mark(&own, dope_sys::file::watch::Kind::File),
        last,
        "one file, one number"
    );
    fs::write(&other, b"more").expect("write beside it");
    assert!(
        told(&watch).is_empty(),
        "nobody asked for the bytes of that one"
    );
    let link = away.join("link");
    hard_link(&own, &link).expect("another name outside");
    let itself = |mark| (Some(mark), "!".to_owned());
    assert_eq!(told(&watch), [itself(last)]);
    for turn in 0..2 {
        fs::write(&link, b"unheard").expect("write");
        assert!(told(&watch).is_empty(), "one word for each mark");
        let next = mark(&own, dope_sys::file::watch::Kind::File);
        assert!(next != last, "no number comes twice");
        last = next;
        let mut file = fs::File::options().append(true).open(&link).expect("open");
        file.write_all(b"heard").expect("write");
        file.write_all(b"again").expect("write");
        assert_eq!(told(&watch), [itself(last)], "{turn}");
    }
    last = mark(&own, dope_sys::file::watch::Kind::File);
    fs::rename(&own, root.join("else")).expect("another name");
    let seen = told(&watch);
    assert_eq!(
        seen,
        [(Some(top), "own".into()), (Some(top), "else".into())]
    );
    fs::write(root.join("else"), b"x").expect("write");
    assert_eq!(told(&watch), [itself(last)], "it hangs on the file");
    for at in [root, away] {
        fs::remove_dir_all(at).expect("remove");
    }
}

/// whoever writes through a mapping is heard when he closes the file
#[test]
fn mapped() {
    use std::os::fd::AsRawFd as _;
    let root = root("mapped");
    let at = root.join("a");
    fs::write(&at, [b'a'; 4096]).expect("write");
    let watch = native::Watch::new().expect("watcher");
    let mark = watch.mark(
        fs::File::open(&at).expect("open").as_fd(),
        dope_sys::file::watch::Kind::File,
    );
    let file = fs::File::options().read(true).write(true).open(&at);
    let file = file.expect("open");
    // SAFETY: a mapping of its own, no longer than the file
    unsafe {
        use libc::{MAP_FAILED, MAP_SHARED, PROT_READ, PROT_WRITE, mmap, munmap};
        use std::ptr::null_mut;
        let modes = PROT_READ | PROT_WRITE;
        let text = mmap(null_mut(), 4096, modes, MAP_SHARED, file.as_raw_fd(), 0);
        assert!(text != MAP_FAILED);
        text.cast::<u8>().write(b'b');
        assert_eq!(munmap(text, 4096), 0);
    }
    assert!(
        told(&watch).is_empty(),
        "the store alone is heard by nobody"
    );
    drop(file);
    assert_eq!(told(&watch), [(Some(mark.expect("mark")), "!".into())]);
    fs::remove_dir_all(root).expect("remove");
}
