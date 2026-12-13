pub mod common;

use common::retry::Case;

#[test]
fn send_retry() -> Result<(), (Case, String)> {
    for case in [
        Case::Partial,
        Case::Updates,
        Case::Failed,
        Case::Flights(100),
        Case::Flights(16_384),
        Case::Flights(67_294),
        Case::Flights(200_000),
        Case::Pressed,
        Case::Released,
        Case::Close,
        Case::Full,
    ] {
        case.run()?;
    }
    Ok(())
}
