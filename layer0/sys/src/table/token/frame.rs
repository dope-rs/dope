pub enum Control<T> {
    Shutdown,
    Tuning(T),
    ClosePrep,
    Unknown,
}
