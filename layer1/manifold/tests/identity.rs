use dope_core::driver::route::KeyTag;
use dope_manifold::network::wire::{Identity, open};

#[test]
fn identity_exact_parts() {
    assert_eq!(std::mem::size_of::<Identity>(), 0);
    let mut rt = Identity;
    let opened = <Identity as open::Runtime<'_, '_, Identity, KeyTag<0>>>::try_open(&mut rt);
    let (Identity, ()) = {
        match opened {
            Ok(parts) => parts,
            Err(cause) => cause.eliminate(),
        }
        .expect("the identity wire must open immediately")
    };
}
