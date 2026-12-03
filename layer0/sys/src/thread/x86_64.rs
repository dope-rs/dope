use std::arch::x86_64;

pub(super) fn crc32() -> Option<bool> {
    let features = x86_64::__cpuid(1);
    Some(features.edx & (1 << 26) != 0 && features.ecx & (1 << 1) != 0)
}
