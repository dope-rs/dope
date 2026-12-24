/// whether a rename may replace an existing file
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rename {
    New,
    Replace,
}
