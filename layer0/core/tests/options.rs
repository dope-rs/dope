use std::time::Duration;

use dope_core::io::socket::option;

#[test]
fn option_bounds() {
    assert_eq!(
        option::Buffer::try_from(usize::MAX),
        Err(option::Error::Buffer {
            actual: usize::MAX,
            maximum: i32::MAX as usize,
        })
    );
    for actual in [Duration::ZERO, Duration::MAX] {
        assert_eq!(
            option::Period::try_from(actual),
            Err(option::Error::Period {
                actual,
                maximum: Duration::from_secs(i32::MAX as u64),
            })
        );
    }
    assert_eq!(
        option::Retries::try_from(0),
        Err(option::Error::Retries {
            actual: 0,
            maximum: i32::MAX as u32,
        })
    );
}
