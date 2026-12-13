use std::{io, mem, num::NonZero};

#[test]
fn terminal_masks() {
    use dope_sys::io::file::{
        native::Dir,
        watch::{Event, Records},
    };
    use dope_uring::Backend;
    use o3::buffer::storage;

    let watch = <Backend as Dir>::Watch::try_new(c".").expect("native watch");

    const HEADER: usize = mem::size_of::<libc::inotify_event>();
    let masks = [
        libc::IN_Q_OVERFLOW,
        libc::IN_MOVE_SELF,
        libc::IN_UNMOUNT | libc::IN_ISDIR,
    ];
    let mut bytes = [0; 1 + HEADER * 3];
    for (index, mask) in masks.into_iter().enumerate() {
        let offset = 1 + index * HEADER + mem::offset_of!(libc::inotify_event, mask);
        bytes[offset..offset + 4].copy_from_slice(&mask.to_ne_bytes());
    }
    // SAFETY: each complete initialized header has zero name length and a nonzero mask.
    let records = Records(unsafe { storage::raw::Tagged::new(&bytes[1..]) });
    let mut events = <Backend as Dir>::watch_events(&watch, records);
    assert_eq!(events.next(), Some(Event::Overflow));
    for mask in &masks[1..] {
        assert_eq!(
            events.next(),
            Some(Event::Invalidated(NonZero::new(*mask).expect("mask")))
        );
    }
    assert_eq!(events.next(), None);
}

#[test]
fn watches_descriptors() -> io::Result<()> {
    use dope_sys::{Errno, io::file::native::Dir};
    use dope_uring::Backend;
    use std::{
        fs::File,
        os::fd::{AsFd as _, AsRawFd as _},
    };

    let file = File::open("Cargo.toml")?;
    assert!(matches!(
        Backend::watch_dir(file.as_fd()),
        Err(Errno::NOT_DIRECTORY)
    ));
    let mut dir = File::open(".")?;
    let mut lower = Vec::new();
    while dir.as_raw_fd() < 10 {
        let next = dir.try_clone()?;
        lower.push(dir);
        dir = next;
    }
    assert!(Backend::watch_dir(dir.as_fd()).expect("watch").is_some());
    Ok(())
}
