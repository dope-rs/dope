#[test]
fn dir() {
    use dope_test::Dir;
    use std::fs::{read, write};
    const BASE: &str = env!("CARGO_TARGET_TMPDIR");
    let other = Dir::new(BASE, "dir");
    write(other.join("kept"), "kept").expect("kept");
    let left = other.with_file_name("dir.0.0");
    let foreign = other.with_file_name("dir.0.1");
    let path;
    {
        use std::{
            fs::{create_dir, create_dir_all},
            os::unix::fs::symlink,
        };
        create_dir_all(left.join("of a killed run")).expect("left");
        write(left.with_file_name("dir.0.0.run"), "").expect("mark");
        create_dir_all(&foreign).expect("foreign");
        let dir = Dir::new(BASE, "dir");
        assert!(!left.exists(), "nobody holds it");
        assert!(foreign.exists(), "nobody has marked it");
        assert_ne!(*dir, *other);
        path = dir.to_path_buf();
        create_dir(dir.join("child")).expect("child");
        write(dir.join("child/data"), "gone").expect("data");
        symlink(&other, dir.join("child/link")).expect("link");
    }
    assert!(!path.exists());
    assert_eq!(read(other.join("kept")).expect("not followed"), b"kept");
}
