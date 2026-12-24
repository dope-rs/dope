use std::{pin, task};

pub mod stand;

struct Inside;

impl dope_fiber::Op for Inside {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        use dope_fiber::Await;
        assert_eq!(left(), None);
        let inner = dope_fiber::Fiber::new(async |fiber| stand::Count(0).wait(fiber).await);
        let ns = turn.now().ns();
        assert_eq!(pin::pin!(inner).poll(turn), task::Poll::Ready(ns));
        task::Poll::Ready(())
    }
}

#[test]
fn inside() {
    use dope_fiber::{Await, Op};
    let body = pin::pin!(dope_fiber::Fiber::new(async |fiber| {
        Inside.wait(fiber).await;
        Inside.wait(fiber).await;
    }));
    assert!(stand::turn(dope_test::Clock::at(42), |turn| body.poll(turn)).is_ready());
}

#[test]
fn least() {
    use crate::stand::due;
    use dope::timer::{Due, Span};
    let now = dope_test::Clock::tick(7);
    assert_eq!(due(now, |turn| turn.now()), (now, Due::NONE));
    let ((), end) = due(now, |turn| {
        for ms in [5, 3, 9] {
            turn.by(now.after(Span::ms(ms)));
        }
    });
    assert_eq!(end, now.after(Span::ms(3)));
}

fn left() -> Option<usize> {
    dope_fiber::Turn::space(|space, _seen| space.spare())
}

#[test]
fn outside() {
    assert_eq!(left(), None);
}

#[test]
fn space() {
    use crate::stand::ZERO;
    use dope_fiber::{Await, Op};
    let body = pin::pin!(dope_fiber::Fiber::new(async |fiber| {
        let first = left();
        assert!(first.is_some());
        stand::Count(0).wait(fiber).await;
        assert_eq!(left(), first);
        assert_eq!(dope_fiber::Turn::space(|_space, _seen| left()), Some(None));
    }));
    assert!(stand::turn(ZERO, |turn| body.poll(turn)).is_ready());
}
