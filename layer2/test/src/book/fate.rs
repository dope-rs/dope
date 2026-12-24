/// whether a write must be found
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fate {
    There,
    Gone,
    Either,
}
