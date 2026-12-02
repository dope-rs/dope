use std::{
    mem::{self, ManuallyDrop},
    ptr,
};

use dope_core::{
    driver::route::{self, kind},
    io::event::{batch::Flow, net::recv},
};

pub fn with_value<'d, T>(
    done: recv::Completion<'d>,
    value: T,
) -> recv::Completion<'d, route::Route, T> {
    #[repr(C)]
    struct Item<T> {
        flow: Flow,
        value: T,
    }

    #[repr(C)]
    struct Entry<'d, T> {
        target: route::Erased<'d, kind::Recv>,
        item: Item<T>,
    }

    const {
        assert!(
            mem::size_of::<Entry<'d, T>>()
                == mem::size_of::<recv::Completion<'d, route::Route, T>>()
        );
        assert!(
            mem::align_of::<Entry<'d, T>>()
                == mem::align_of::<recv::Completion<'d, route::Route, T>>()
        );
    }
    let (target, flow, ()) = done.into_parts();
    let entry = ManuallyDrop::new(Entry {
        target,
        item: Item { flow, value },
    });
    // SAFETY: Completion is transparent over repr(C) Entry(target, Item), and
    // Item is repr(C) (flow, value). The original native token/flow and valid T
    // initialize those exact fields; ManuallyDrop transfers T only once.
    unsafe {
        ptr::from_ref(&*entry)
            .cast::<recv::Completion<'d, route::Route, T>>()
            .read()
    }
}
