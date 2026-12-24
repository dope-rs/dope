/// encryption level
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Level {
    Initial,
    Hand,
    App,
}
