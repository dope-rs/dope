use dope::native;
use dope_fiber::{Service as _, file, resource::signal, several};

const LONG: std::time::Duration = std::time::Duration::from_secs(30);

/// sends a signal to this process, after its fiber has begun to wait
fn later(name: &'static str) {
    use std::thread::spawn;
    spawn(move || {
        use std::thread::sleep;
        sleep(std::time::Duration::from_millis(50));
        send(name);
    });
}

fn send(name: &str) {
    use std::process::{Command, id};
    let status = Command::new("kill")
        .arg(name)
        .arg(id().to_string())
        .status()
        .expect("kill");
    assert!(status.success());
}

struct Wait(&'static str);

impl dope_fiber::Service for Wait {
    type Input = signal::Stop;
    type Output = ();

    async fn serve(&mut self, stop: signal::Stop, fiber: &mut dope_fiber::Frame) {
        use dope_fiber::{Await, Op};
        for _ in 0..100 {
            let now = stop.told().now_or_never().wait(fiber).await;
            assert_eq!(now, None);
        }
        later(self.0);
        let race = dope_fiber::time::sleep(LONG).select(stop.told());
        assert_eq!(race.wait(fiber).await, several::Either::Right(()));
    }
}

struct Late;

impl dope_fiber::Service for Late {
    type Input = signal::Stop;
    type Output = ();

    async fn serve(&mut self, stop: signal::Stop, fiber: &mut dope_fiber::Frame) {
        use dope_fiber::{Await, Op};
        send("-TERM");
        let span = std::time::Duration::from_millis(10);
        for _ in 0..500 {
            dope_fiber::time::sleep(span).wait(fiber).await;
            if stop.told().now_or_never().wait(fiber).await.is_some() {
                break;
            }
        }
        for _ in 0..2 {
            let now = stop.told().now_or_never().wait(fiber).await;
            assert_eq!(now, Some(()));
        }
    }
}

struct Behind;

impl dope_fiber::Service for Behind {
    type Input = (signal::Stop, file::Dir);
    type Output = Result<usize, file::Fault>;

    async fn serve(
        &mut self,
        (_stop, home): Self::Input,
        fiber: &mut dope_fiber::Frame,
    ) -> Self::Output {
        use dope_fiber::Await;
        let this = home.open("Cargo.toml").wait(fiber).await?;
        let start = this.read(0, 64).wait(fiber).await?;
        Ok(start.len())
    }
}

struct Second;

impl dope_fiber::Service for Second {
    type Input = (signal::Stop, signal::Stop);
    type Output = ();

    async fn serve(&mut self, _: Self::Input, _: &mut dope_fiber::Frame) {
        panic!("duplicate listener started");
    }
}

struct Short;

impl dope_fiber::Service for Short {
    type Input = signal::Stop;
    type Output = ();

    async fn serve(&mut self, _: signal::Stop, _: &mut dope_fiber::Frame) {}
}

struct Plain;

impl dope_fiber::Service for Plain {
    type Input = ();
    type Output = ();

    async fn serve(&mut self, (): (), fiber: &mut dope_fiber::Frame) {
        use dope_fiber::Await;
        later("-TERM");
        dope_fiber::time::sleep(LONG).wait(fiber).await;
    }
}

fn wait(name: &'static str) {
    let end = Wait(name).run::<native::Engine, (), 1>(());
    end.expect("worker");
}

#[test]
#[ignore = "child"]
fn terminate() {
    wait("-TERM");
}

#[test]
#[ignore = "child"]
fn interrupt() {
    wait("-INT");
}

#[test]
#[ignore = "child"]
fn late() {
    let end = Late.run::<native::Engine, (), 1>(());
    end.expect("worker");
}

#[test]
#[ignore = "child"]
fn behind() {
    use std::path::Path;
    let home = Path::new(env!("CARGO_MANIFEST_DIR"));
    let count = Behind.run::<native::Engine, (), 1>(((), home));
    assert_eq!(count.expect("worker").expect("file"), 64);
}

#[test]
#[ignore = "child"]
fn second() {
    use dope_fiber::resource::Error;
    use std::io::ErrorKind;
    let end = Second.run::<native::Engine, (), 1>(((), ()));
    assert!(matches!(
        end,
        Err(Error::Open(several::Either::Right(cause)))
            if cause.kind() == ErrorKind::AlreadyExists
    ));
}

/// one service behind the other in one process
#[test]
#[ignore = "child"]
fn again() {
    for _ in 0..3 {
        Short.run::<native::Engine, (), 1>(()).expect("worker");
    }
    wait("-TERM");
}

#[test]
#[ignore = "child"]
fn plain() {
    let _ = Plain.run::<native::Engine, (), 1>(());
}

#[test]
fn heard() {
    for name in [
        "terminate",
        "interrupt",
        "late",
        "behind",
        "second",
        "again",
    ] {
        dope_test::Child::new(name).lives();
    }
}

#[test]
fn unheard() {
    use std::os::unix::process::ExitStatusExt;
    let status = dope_test::Child::new("plain").output().status;
    assert_eq!((status.code(), status.signal()), (None, Some(15)));
}
