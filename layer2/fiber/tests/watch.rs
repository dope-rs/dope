use std::{fs, io, num::NonZero, os::fd::AsFd as _, pin::Pin, time::Duration};

use dope::{
    core::{
        Backend, Errno,
        dope_sys::io::file::{native::Dir, watch::Event},
        driver::{
            route::KeyTag,
            settings::{Config, claim::Needs},
        },
        executor::{drive, session::PROPAGATE},
    },
    manifold::file::read::{self, Operation},
};
use dope_fiber::{session::Drive as _, task::Task};
use dope_test::{
    harness::{Executor, GUARD, support::file::Directory},
    turn,
};
use o3::{
    buffer::{resident, storage::Owned},
    mem::{Lease, Rejected},
};

pub mod common;
use common::{First as _, file::Profile, poll::Probe as _};

#[test]
fn watch_registration() -> io::Result<()> {
    check_watch::<<Backend as Dir>::Watch>()
}

fn check_watch<W>() -> io::Result<()>
where
    Backend: Dir<Watch = W>,
{
    const IN_MOVE_SELF: u32 = 0x0800;
    let dir = Directory::try_new("fiber_file_watch", |result| result.expect("remove fixture"))
        .expect("file fixture");
    let path = dir.path().join("watched");
    fs::create_dir(&path)?;
    let folder = fs::File::open(&path)?;
    let watch: Option<W> = Backend::watch_dir(folder.as_fd()).expect("watch admission");
    assert_eq!(watch.is_some(), Backend::WATCH_CHANGES);
    let Some(native) = watch else {
        return Ok(());
    };
    let data = dir.path().join("data");
    let next = dir.path().join("next");
    let first = path.join("first");
    let second = path.join("second");
    fs::write(&data, b"abc")?;
    fs::write(&next, b"abc")?;
    fs::rename(data, &first)?;
    let layout = read::Layout::<KeyTag<0>>::try_new(NonZero::<u32>::MIN.saturating_add(1))
        .expect("two request slots");
    Executor(
        (),
        Needs::from_tree(&layout)
            .and_then(|needs| needs.apply_to(Config::for_profile::<Profile>()))
            .expect("watch layout"),
    )
    .try_clean(|core, domain: &mut resident::Domain, seed| {
        let (payer, key) = seed.route().split();
        let storage = layout.try_storage().expect("request slots");
        let (reader, _) = read::Reader::try_new(&storage, core.driver(), key).expect("reader");
        let port = storage.port();
        let budget = domain
            .try_budget(512, payer)
            .expect("resident budget")
            .any();
        let output = Owned::try_allocate(budget, 8).expect("small output");
        let request =
            read::Read::try_new(native, Lease::open(read::Release::default(), output), ())
                .map_err(Rejected::discard)
                .expect("nonempty read");
        PROPAGATE
            .run(core, reader, GUARD, |app| {
                let result = app
                    .drive(GUARD, Operation::new(port, request))
                    .expect("small read")
                    .map_err(Rejected::discard)
                    .expect("read admission");
                let (request, cause) = result.err().expect("small record").into_parts();
                assert_eq!(cause, read::Error::System(Errno::INVALID_ARGUMENT));
                let (native, output, ()) = request.into_parts();
                drop(output);
                let output = Owned::try_allocate(budget, 512).expect("record buffer");
                let address = output.as_ref().as_ptr();
                let mut request =
                    read::Read::try_new(native, Lease::open(read::Release::default(), output), ())
                        .map_err(Rejected::discard)
                        .expect("record capacity");
                for name in [c"first", c"second"] {
                    let mut op = Task::new(Operation::new(port, request));
                    if name == c"second" {
                        assert!(
                            app.drive(GUARD, turn::TEST.poll_once(Pin::new(&mut op)))
                                .expect("empty read admitted")
                                .is_none()
                        );
                        assert!(matches!(
                            app.run(Duration::from_millis(1)),
                            Err(drive::Error::Timeout)
                        ));
                        fs::rename(&next, &second).expect("rename");
                    }
                    let batch = app
                        .drive(GUARD, Pin::new(&mut op))
                        .expect("watch completes")
                        .map_err(Rejected::discard)
                        .expect("read admission")
                        .map_err(Rejected::discard)
                        .expect("native records");
                    let mut events = batch.events();
                    assert!(matches!(
                        events.next(),
                        Some(Event::MovedIn(bytes)) if bytes.starts_with(name.to_bytes_with_nul())
                    ));
                    assert_eq!(events.next(), None);
                    request = batch.into_read();
                    assert_eq!(request.output().as_ref().as_ptr(), address);
                }
                let moved = path.with_extension("moved");
                fs::rename(&path, &moved).expect("move parent");
                fs::rename(&moved, &path).expect("restore fixture");
                let batch = app
                    .drive(GUARD, Operation::new(port, request))
                    .expect("parent event")
                    .map_err(Rejected::discard)
                    .expect("read admission")
                    .map_err(Rejected::discard)
                    .expect("native records");
                assert_eq!(
                    batch.events().next(),
                    Some(Event::Invalidated(
                        NonZero::new(IN_MOVE_SELF).expect("mask"),
                    ))
                );
                let (_, output, ()) = batch.into_read().into_parts();
                let native: W = Backend::watch_dir(folder.as_fd())
                    .expect("new registration")
                    .expect("missing watch");
                let request = read::Read::try_new(native, output, ())
                    .map_err(Rejected::discard)
                    .expect("reuse buffer");
                let mut op = Task::new(Operation::new(port, request));
                assert!(
                    app.drive(GUARD, turn::TEST.poll_once(Pin::new(&mut op)))
                        .expect("empty read admitted")
                        .is_none()
                );
                assert!(matches!(
                    app.run(Duration::from_millis(1)),
                    Err(drive::Error::Timeout)
                ));
                drop(op);
                assert_eq!(budget.resident(), 512);
            })
            .expect("native quiescence");
        assert_eq!(budget.resident(), 0);
    })
    .expect("native lifecycle");
    fs::remove_file(first)?;
    fs::remove_file(second)
}
