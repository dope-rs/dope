/// what to flush to disk
#[derive(Clone, Copy)]
pub enum Sync {
    /// data and the metadata needed to read it
    Data,
    /// data and all metadata
    All,
}
