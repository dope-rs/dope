use crate::{far, pools, world};

/// the orders sent on a lane, with their numbers
pub(super) fn orders(text: &str) -> Vec<(u8, u8)> {
    let orders = text.lines().map(|line| {
        let (number, query) = line.split_once(':').expect("a question");
        let words = [number, query].map(str::parse);
        words.map(|word| word.expect("a number")).into()
    });
    orders.collect()
}

/// answers in any order reach their askers
#[test]
fn own() {
    world::held::<pools::Users>(&[2], 2, |t| {
        t.up(0);
        t.up(1);
        for round in 0..8 {
            for who in 0..8 {
                t.ask(who, 10 * round + who as u8);
            }
            t.lab.calm();
            let mut all = Vec::new();
            for row in [0, 1] {
                let orders = orders(&t.got(row));
                assert_eq!(orders.len(), 4);
                all.extend(orders.into_iter().map(|order| (row, order)));
            }
            all.rotate_left(round.into());
            for (row, (number, query)) in all.into_iter().rev() {
                assert!(!t.order(row, number.into()).is_left());
                t.say(row, &[far::done(number, b"", query)]);
                t.lab.calm();
            }
            for who in 0..8 {
                t.read(who, Ok(10 * round + who as u8), b"");
            }
        }
    });
}

/// an asker leaves with a piece unread: its lane hears it once, the others get their answers
#[test]
fn gone() {
    world::held::<pools::Users>(&[1], 1, |t| {
        use crate::{
            askers::Act,
            far::{fail, part},
        };
        t.up(0);
        t.ask(0, 1);
        t.ask(1, 2);
        t.lab.calm();
        assert_eq!(t.got(0), "0:1\n1:2\n");
        assert_eq!(t.lab.work.host.lines[0].book.gone, []);
        t.say(0, &[part(0, b"x")]);
        t.tell(0, Act::End);
        t.lab.calm();
        assert_eq!(t.lab.work.host.lines[0].book.gone, [0]);
        assert!(t.order(0, 0).is_left());
        assert!(!t.order(0, 1).is_left());
        t.say(0, &[part(0, b"y"), far::done(1, b"z", 2), fail(0)]);
        t.lab.calm();
        t.read(1, Ok(2), b"z");
        assert_eq!(t.lab.work.host.lines[0].book.gone, [0]);
    });
}

/// numbers are reused in the order they came back
#[test]
fn queue() {
    world::held::<pools::Users>(&[1], 1, |t| {
        t.up(0);
        let mut numbers = [0, 1, 2, 3];
        for back in [[2, 0, 3, 1], [1, 2, 3, 0], [3, 2, 1, 0], [0, 1, 2, 3]] {
            for who in 0..4 {
                t.ask(who, who as u8);
            }
            t.lab.calm();
            let orders = orders(&t.got(0));
            let given: Vec<_> = orders.into_iter().map(|order| order.0).collect();
            assert_eq!(given, numbers);
            numbers = back.map(|at| numbers[at]);
            t.say(0, &numbers.map(|number| far::done(number, b"", 0)));
            t.lab.calm();
            for who in 0..4 {
                t.read(who, Ok(0), b"");
            }
        }
    });
}
