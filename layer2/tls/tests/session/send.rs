use crate::common::retry::Case;

#[test]
fn retry_send() -> Result<(), (Case, String)> {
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
