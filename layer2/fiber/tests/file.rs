use dope::{file::path, native};
use std::{fs, rc};

#[test]
fn whole() {
    Case::Whole.run();
}

#[test]
fn stage() {
    Case::Stage.run();
}

#[test]
fn pairs() {
    Case::Pairs.run();
}

#[test]
fn drops() {
    Case::Drops.run();
}

#[test]
fn long() {
    Case::Long.run();
}

#[test]
fn errors() {
    Case::Errors.run();
}

enum Case {
    Whole,
    Stage,
    Pairs,
    Drops,
    Long,
    Errors,
}

impl Case {
    fn run(self) {
        dope_fiber::Service::run::<native::Engine, (), 2>(self, ())
            .expect("worker")
            .expect("files");
    }
}

#[test]
fn beside() {
    dope_fiber::Service::run::<native::Engine, (), 9>(Pair, ((), ()))
        .expect("worker")
        .expect("files");
}

const PAGE: usize = 65536;

struct Pair;

impl dope_fiber::Service for Pair {
    type Input = (
        dope_fiber::file::Files<8, PAGE>,
        dope_fiber::file::Files<2, 4096>,
    );
    type Output = Result<(), dope_fiber::file::Fault>;

    async fn serve(
        &mut self,
        (first, second): Self::Input,
        fiber: &mut dope_fiber::Frame,
    ) -> Self::Output {
        use dope_fiber::{Await, several::TryJoin};
        use std::array::from_fn;
        let home = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "beside");
        let dir = rc::Rc::new(fs::File::open(&home).expect("directory").into());
        let file = rc::Rc::new(first.stage(&dir, 0o600).wait(fiber).await?);
        let bytes = b"abcdefghi";
        first.write(&file, 0, bytes).wait(fiber).await?;
        let reads = from_fn::<_, 9, _>(|i| second.read(&file, i as u64, 1));
        let replies = reads.try_join().wait(fiber).await?;
        assert!(replies.eq(bytes.chunks(1)));
        Ok(())
    }
}

fn name(bytes: &[u8]) -> path::Relative<'_> {
    path::Relative::parse(bytes).expect("relative")
}

fn failure(reply: Result<dope::file::File, dope_fiber::file::Fault>, code: i32) {
    use dope_sys::kernel;
    use std::{io, num::NonZeroI32};
    let fault = reply.err().expect("open failed");
    let dope_fiber::file::Fault::File(cause) = fault else {
        panic!("{fault:?}")
    };
    let cause = kernel::Error::from(cause);
    assert_eq!(NonZeroI32::from(cause).get(), code);
    let message = fault.to_string();
    assert_eq!(message, io::Error::from_raw_os_error(code).to_string());
}

impl dope_fiber::Service for Case {
    type Input = dope_fiber::file::Files<8, PAGE>;
    type Output = Result<(), dope_fiber::file::Fault>;

    async fn serve(&mut self, port: Self::Input, fiber: &mut dope_fiber::Frame) -> Self::Output {
        use dope::file::How;
        use dope_fiber::{Await, Op, several::TryJoin};
        use dope_sys::file::Open;
        let home = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "fiber");
        let dir = rc::Rc::new(fs::File::open(&home).expect("directory").into());
        let file = if matches!(self, Self::Stage) {
            port.stage(&dir, 0o600).wait(fiber).await?
        } else {
            use dope_sys::file::{CREATE, EXCL, RDWR};
            let how = How::new(CREATE | EXCL | RDWR, 0o600);
            port.open(&dir, name(b"first"), how).wait(fiber).await?
        };
        let file = rc::Rc::new(file);
        match self {
            Self::Whole => {
                let data: Vec<_> = (0..100_000).map(|i| (i ^ (i >> 9)) as u8).collect();
                for (i, bytes) in data.chunks(PAGE).enumerate() {
                    port.write(&file, (i * PAGE) as u64, bytes)
                        .wait(fiber)
                        .await?;
                }
                port.sync(&file, dope_sys::file::Sync::All)
                    .wait(fiber)
                    .await?;
                let mut at = 0;
                for most in [1, 3000, 3072].into_iter().cycle() {
                    let bytes = port.read(&file, at as u64, most).wait(fiber).await?;
                    if bytes.is_empty() {
                        break;
                    }
                    assert!(bytes.len() <= most.min(PAGE as u32) as usize);
                    assert_eq!(bytes, &data[at..at + bytes.len()]);
                    at += bytes.len();
                }
                assert_eq!(at, data.len());
                assert_eq!(
                    port.read(&file, 0, u32::MAX).wait(fiber).await?,
                    &data[..PAGE]
                );
                use dope_sys::file::Rename;
                port.link(&file, &dir, name(b"new")).wait(fiber).await?;
                let taken = port
                    .rename(&dir, name(b"first"), name(b"new"), Rename::New)
                    .wait(fiber)
                    .await;
                assert!(matches!(
                    taken,
                    Err(dope_fiber::file::Fault::File(Open::Exists(_)))
                ));
                port.remove(&dir, name(b"new")).wait(fiber).await?;
                port.rename(&dir, name(b"first"), name(b"new"), Rename::New)
                    .wait(fiber)
                    .await?;
                port.open(&dir, name(b"new"), How::READ).wait(fiber).await?;
                port.remove(&dir, name(b"new")).wait(fiber).await?;
                failure(
                    port.open(&dir, name(b"new"), How::READ).wait(fiber).await,
                    2,
                );
            }
            Self::Stage => {
                port.write(&file, 0, b"one").wait(fiber).await?;
                port.write(&file, 3, b"two").wait(fiber).await?;
                failure(
                    port.open(&dir, name(b"new"), How::READ).wait(fiber).await,
                    2,
                );
                port.link(&file, &dir, name(b"new")).wait(fiber).await?;
                let new = rc::Rc::new(port.open(&dir, name(b"new"), How::READ).wait(fiber).await?);
                let bytes = port.read(&new, 0, 10).into_owned().wait(fiber).await?;
                assert_eq!(&*bytes, b"onetwo");
            }
            Self::Pairs => {
                port.write(&file, 0, b"abcdef").wait(fiber).await?;
                let both = (port.read(&file, 0, 3), port.read(&file, 3, 3));
                let (left, right) = both.try_join().wait(fiber).await?;
                assert_eq!(left, b"abc");
                assert_eq!(right, b"def");
            }
            Self::Drops => {
                use dope_fiber::several::Either;
                port.write(&file, 0, b"read").wait(fiber).await?;
                let data = vec![7; PAGE];
                let late = port.write(&file, 8, &data);
                assert!(late.now_or_never().wait(fiber).await.is_none());
                assert_eq!(port.read(&file, 0, 4).wait(fiber).await?, b"read");
                let late = port.write(&file, 8, &data);
                let first = port.read(&file, 0, 4).into_owned().select(late);
                match first.wait(fiber).await {
                    Either::Left(bytes) => assert_eq!(&*bytes?, b"read"),
                    Either::Right(written) => written?,
                }
                port.write(&file, 4, b"next").wait(fiber).await?;
                assert_eq!(port.read(&file, 0, 8).wait(fiber).await?, b"readnext");
                let tail = port.read(&file, 8, PAGE as u32).wait(fiber).await?;
                assert!(tail.is_empty() || tail == data);
            }
            Self::Long => {
                use dope_manifold::desk::Miss;
                let long = vec![1; PAGE + 1];
                assert_eq!(
                    port.write(&file, 0, &long).wait(fiber).await,
                    Err(dope_fiber::file::Fault::Miss(Miss::Long))
                );
                let path = format!("{}ab", "a/".repeat(PAGE / 2 - 1));
                assert!(matches!(
                    port.open(&dir, name(path.as_bytes()), How::READ)
                        .wait(fiber)
                        .await,
                    Err(dope_fiber::file::Fault::File(Open::Long(_)))
                ));
                port.write(&file, 0, b"ok").wait(fiber).await?;
                assert_eq!(port.read(&file, 0, 3).wait(fiber).await?, b"ok");
            }
            Self::Errors => {
                use dope::file::path::Error;
                use dope_sys::file::WRITE;
                use std::fs::create_dir;
                failure(
                    port.open(&dir, name(b"absent"), How::READ)
                        .wait(fiber)
                        .await,
                    2,
                );
                create_dir(home.join("child")).expect("child");
                let how = How::new(WRITE, 0);
                failure(port.open(&dir, name(b"child"), how).wait(fiber).await, 21);
                let Err(Error::Nul { position }) = path::Relative::parse(b"first\0tail") else {
                    panic!("expected a zero byte in the name")
                };
                assert_eq!(position, 5);
                port.open(&dir, name(b"first"), How::READ)
                    .wait(fiber)
                    .await?;
            }
        }
        Ok(())
    }
}

struct Says;

#[dope_fiber::service]
impl Says {
    async fn serve(&mut self, files: dope_fiber::file::Files<1, 4096>) {
        files.warn("no room".into()).await.expect("said");
    }
}

/// a line from a resource appears in the log
#[test]
fn says() {
    use dope_test::Told;
    dope_fiber::Service::run::<native::Engine, Told, 1>(Says, ()).expect("worker");
    assert_eq!(Told::said(), ["warn no room"]);
}
