#[derive(Clone, Copy, Eq, PartialEq, engine::WorkGraph)]
#[work(core = ::engine::core)]
#[repr(u8)]
pub enum r#Work {
    Application,
    Output,
    Transport,
}
