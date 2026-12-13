pub(super) fn effective_group() -> libc::gid_t {
    unsafe { libc::getegid() }
}
