use dope_sys::file::watch;
use std::{fs, os::fd::AsFd as _, path};

/// the changes in order: a name with its directory, `!` for a removed one, `?` for an overflow
fn told(watch: &native::Watch) -> Vec<(Option<watch::Dir>, String)> {
    use std::mem::MaybeUninit;
    let mut found = Vec::new();
    let mut room = [MaybeUninit::uninit(); 4096];
    while let Some(changes) = watch.read(&mut room).expect("read") {
        use dope_sys::file::watch::Change;
        found.extend(changes.map(|change| match change {
            Change::Name(dir, name) => (Some(dir), String::from_utf8_lossy(name).into_owned()),
            Change::Gone(dir) => (Some(dir), "!".into()),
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

fn enter(watch: &native::Watch, at: &path::Path) -> watch::Dir {
    let dir = fs::File::open(at).expect("open");
    watch.dir(dir.as_fd()).expect("watch")
}

/// one watcher for three directories, and silence from one that was left
#[test]
fn many() {
    use std::fs::rename;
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
    rename(&one, root.join(&long)).expect("a folder with another name");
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
    let ask = |at| watch.dir(fs::File::open(at).expect("open").as_fd()).err();
    let cause = io::Error::from_raw_os_error(ENOTDIR);
    assert_eq!(
        ask("Cargo.toml"),
        Some(file::watch::Error::Kind(cause.into()))
    );
    // the number of proc in linux/magic.h
    assert_eq!(ask("/proc/self"), Some(file::watch::Error::Foreign(0x9fa0)));
}
