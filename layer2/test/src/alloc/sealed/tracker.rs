use std::ptr;

/// install as `#[global_allocator]` to count allocations and inject refusals per thread
pub struct Tracker;

fn granted(pointer: *mut u8, bytes: usize) -> *mut u8 {
    if !pointer.is_null() {
        let one = crate::alloc::Activity {
            allocs: 1,
            bytes,
            ..crate::alloc::Activity::NONE
        };
        one.record();
    }
    pointer
}

// SAFETY: exact System pointer and layout on every allocation and release
unsafe impl std::alloc::GlobalAlloc for Tracker {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        if crate::alloc::Limit::is_over(layout.size()) {
            return ptr::null_mut();
        }
        // SAFETY: caller-provided nonempty allocation layout
        granted(unsafe { std::alloc::System.alloc(layout) }, layout.size())
    }

    unsafe fn alloc_zeroed(&self, layout: std::alloc::Layout) -> *mut u8 {
        if crate::alloc::Limit::is_over(layout.size()) {
            return ptr::null_mut();
        }
        // SAFETY: caller-provided nonempty allocation layout
        granted(
            unsafe { std::alloc::System.alloc_zeroed(layout) },
            layout.size(),
        )
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: std::alloc::Layout) {
        let gone = crate::alloc::Activity {
            frees: 1,
            released: layout.size(),
            ..crate::alloc::Activity::NONE
        };
        gone.record();
        // SAFETY: matching system allocation and original layout
        unsafe { std::alloc::System.dealloc(pointer, layout) };
    }

    unsafe fn realloc(
        &self,
        pointer: *mut u8,
        layout: std::alloc::Layout,
        bytes: usize,
    ) -> *mut u8 {
        if crate::alloc::Limit::is_over(bytes) {
            return ptr::null_mut();
        }
        // SAFETY: matching system allocation and admitted replacement size
        let current = unsafe { std::alloc::System.realloc(pointer, layout, bytes) };
        if !current.is_null() {
            let both = crate::alloc::Activity {
                allocs: 1,
                bytes,
                frees: 1,
                released: layout.size(),
            };
            both.record();
        }
        current
    }
}
