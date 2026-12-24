#[test]
fn dir() {
    use dope_test::Dir;
    use std::fs::{read, write};
    const BASE: &str = env!("CARGO_TARGET_TMPDIR");
    let other = Dir::new(BASE, "dir");
    write(other.join("kept"), "kept").expect("kept");
    let path;
    {
        use std::{fs::create_dir, os::unix::fs::symlink};
        let dir = Dir::new(BASE, "dir");
        assert_ne!(*dir, *other);
        path = dir.to_path_buf();
        create_dir(dir.join("child")).expect("child");
        write(dir.join("child/data"), "gone").expect("data");
        symlink(&other, dir.join("child/link")).expect("link");
    }
    assert!(!path.exists());
    assert_eq!(read(other.join("kept")).expect("not followed"), b"kept");
}
