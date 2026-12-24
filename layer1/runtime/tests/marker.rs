#[test]
fn marker() {
    use dope_runtime::{Marker, Notify as _};
    use dope_test::Dir;
    use std::{fs::write, io::ErrorKind, os::unix::fs::symlink};
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "marker");
    let (path, other) = (dir.join("ready"), dir.join("other"));
    write(&path, "left by a crash").expect("stale");
    let marker = Marker::new(path.clone()).expect("marker");
    assert!(!path.exists(), "it is gone before a worker starts");
    marker.ready().expect("ready");
    assert!(path.exists());
    let marker = Marker::new(path.clone()).expect("again");
    symlink(&other, &path).expect("link");
    let Err(refused) = marker.ready() else {
        panic!("a link is not followed")
    };
    assert_eq!(refused.cause.kind(), ErrorKind::AlreadyExists);
    let text = format!("cannot write {}: ", path.display());
    assert!(refused.to_string().starts_with(&text), "{refused}");
    assert!(!other.exists());
    None::<Marker>.ready().expect("nothing to do");
}
