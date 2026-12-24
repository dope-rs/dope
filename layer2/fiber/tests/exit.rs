use dope_fiber::time;
use std::{error, fmt};

#[derive(Debug)]
struct Outer(Inner);

#[derive(Debug)]
struct Inner(time::Elapsed);

impl fmt::Display for Outer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the report was not sent")
    }
}

impl fmt::Display for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the server does not answer")
    }
}

impl error::Error for Outer {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        Some(&self.0)
    }
}

impl error::Error for Inner {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        Some(&self.0)
    }
}

const SAID: &str = "the report was not sent: the server does not answer: the time is over";

#[test]
fn exit() {
    use dope_fiber::{Exit, resource::Error, several::Either};
    let fails = || Outer(Inner(time::Elapsed { sent: false }));
    let ways: [Exit; 3] = [
        fails().into(),
        Error::<Outer>::Open(fails()).into(),
        Error::<Either<Outer, Inner>>::Open(Either::Left(fails())).into(),
    ];
    for said in ways {
        assert_eq!(format!("{said:?}"), SAID);
    }
}
