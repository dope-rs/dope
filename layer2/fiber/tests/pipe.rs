use dope::native;
use dope_fiber::{
    Service as _,
    file::{pipe, wires},
    several,
};
use std::{
    io::{self, Read as _, Write as _},
    os::unix::net,
    path,
};

const SHORT: std::time::Duration = std::time::Duration::from_millis(50);

/// a socket of this test, and what is done with each that comes
fn door(
    dir: &dope_test::Dir,
    mut act: impl FnMut(net::UnixStream) -> io::Result<()> + Send + 'static,
) -> path::PathBuf {
    use std::{os::unix::net::UnixListener, thread::spawn};
    let path = dir.join("door");
    let door = UnixListener::bind(&path).expect("a socket");
    spawn(move || {
        while let Ok((peer, _)) = door.accept() {
            let _ = act(peer);
        }
    });
    path
}

#[dope_fiber::fiber]
async fn say(out: &mut pipe::Out, text: &[u8]) -> Result<(), pipe::Cut> {
    for part in text.chunks(100_000) {
        out.send(part).await?;
    }
    Ok(())
}

#[dope_fiber::fiber]
async fn hear(come: &mut pipe::Come, count: usize) -> Result<Vec<u8>, pipe::Cut> {
    let mut all = Vec::new();
    while all.len() < count
        && let Some(bytes) = come.read().await?
    {
        all.extend(bytes);
    }
    Ok(all)
}

struct Echo(path::PathBuf);

#[dope_fiber::service]
impl Echo {
    async fn serve(&mut self, wires: wires::Wires<1>) {
        let text: Vec<u8> = (0..1 << 20).map(|at: u32| (at % 251) as u8).collect();
        for _ in 0..3 {
            use dope_fiber::file::pipe::Pipe;
            let Pipe { mut come, mut out } = wires.dial(&self.0).await.expect("somebody");
            let second = wires
                .dial(&self.0)
                .select(dope_fiber::time::sleep(SHORT))
                .await;
            assert!(
                matches!(second, several::Either::Right(())),
                "one at a time"
            );
            // a read that is given up loses nothing
            assert!(matches!(
                come.read().select(dope_fiber::time::sleep(SHORT)).await,
                several::Either::Right(())
            ));
            let both = (say(&mut out, &text), hear(&mut come, text.len()));
            let (said, heard) = both.join().await;
            assert_eq!(said, Ok(()));
            assert!(
                heard.as_ref() == Ok(&text),
                "{:?}",
                heard.map(|it| it.len())
            );
            // our end is heard over there, and theirs here
            assert_eq!(out.finish().await, Ok(()));
            assert_eq!(come.read().await, Ok(None));
        }
    }
}

#[test]
fn echo() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "echo");
    let path = door(&dir, |mut peer| {
        let mut room = vec![0; 70_000];
        loop {
            match peer.read(&mut room)? {
                0 => return Ok(()),
                count => peer.write_all(&room[..count])?,
            }
        }
    });
    Echo(path)
        .run::<native::Engine, (), 1>(())
        .expect("a service");
}

struct Slow(path::PathBuf);

#[dope_fiber::service]
impl Slow {
    async fn serve(&mut self, wires: wires::Wires<2>) {
        use dope_fiber::file::wires::Fault;
        use std::{io::ErrorKind, path::Path};
        // whoever listens there does not read yet: the message is given up, and goes with the next one
        let mut pipe = wires.dial(&self.0).await.expect("somebody");
        let text = vec![7; 4 << 20];
        let half = pipe.out.send(&text).select(dope_fiber::time::sleep(SHORT));
        assert!(matches!(half.await, several::Either::Right(())));
        assert_eq!(pipe.out.send(b"more").await, Ok(()));
        assert_eq!(pipe.out.finish().await, Ok(()));
        assert_eq!(pipe.come.read().await, Ok(Some(b"4194308 true".to_vec())));

        let none = self.0.with_file_name("none");
        let end = wires.dial(&none).await;
        assert!(matches!(end, Err(Fault::Dial(why)) if why.kind() == ErrorKind::NotFound));
        let long = Path::new("/").join("x".repeat(200));
        assert!(matches!(wires.dial(&long).await, Err(Fault::Path(_))));
    }
}

#[test]
fn slow() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "slow");
    let path = door(&dir, |mut peer| {
        use std::thread::sleep;
        sleep(4 * SHORT);
        let mut all = Vec::new();
        peer.read_to_end(&mut all)?;
        let is_right = all.ends_with(b"\x07more") && all[..4 << 20].iter().all(|byte| *byte == 7);
        // in one piece, for the other side reads once
        peer.write_all(format!("{} {is_right}", all.len()).as_bytes())
    });
    Slow(path)
        .run::<native::Engine, (), 1>(())
        .expect("a service");
}
