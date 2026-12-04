use crate::service::sync::{Frozen, Scan};

pub trait Sealed {}

impl Sealed for Frozen {}
impl Sealed for Scan {}
