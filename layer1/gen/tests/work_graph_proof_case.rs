#[derive(Clone, Copy, Eq, PartialEq, engine::WorkGraph)]
#[work(core = ::engine::core)]
#[repr(u8)]
pub enum r#Work {
    Application,
    Output,
    Transport,
}

#[test]
fn generated_cycle() {
    let mut work = WorkGraph::new();
    assert_eq!(WorkGraph::SLOTS, 3);
    for expected in [
        Work::Application,
        Work::Output,
        Work::Transport,
        Work::Application,
    ] {
        assert!(work.take() == expected);
    }
}
