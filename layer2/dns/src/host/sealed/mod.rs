pub(super) mod name;

use o3::buffer::storage::text::Ascii;

use crate::host::{Error, Name};

const MAX_PRESENTATION_LEN: usize = 253;
const MIN_PRESENTATION_LEN: usize = 1;
const MAX_LABEL_LEN: usize = 63;
const MIN_LABEL_LEN: usize = 1;
const LABEL: u128 = {
    let mut set = 0;
    let mut byte = 0u8;
    while byte.is_ascii() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') {
            set |= 1 << byte;
        }
        byte += 1;
    }
    set
};

fn assemble<'a>(total: usize, labels: impl Iterator<Item = &'a [u8]>) -> Result<Name, Error> {
    if total < MIN_PRESENTATION_LEN {
        return Err(Error::NameLength {
            actual: total,
            minimum: MIN_PRESENTATION_LEN,
            maximum: MAX_PRESENTATION_LEN,
        });
    }
    let mut bytes = Ascii::try_new(total).map_err(Error::Capacity)?;
    {
        let mut output = bytes.slots();
        let mut offset = 0;
        for (index, label) in labels.enumerate() {
            if !(MIN_LABEL_LEN..=MAX_LABEL_LEN).contains(&label.len()) {
                return Err(Error::LabelLength {
                    index,
                    actual: label.len(),
                    minimum: MIN_LABEL_LEN,
                    maximum: MAX_LABEL_LEN,
                });
            }
            if index != 0 {
                for dot in output.by_ref().take(1) {
                    if dot.try_lower::<{ 1 << b'.' }>(b'.').is_err() {
                        unreachable!("dot");
                    }
                }
                offset += 1;
            }
            if label.first() == Some(&b'-') {
                return Err(Error::LabelHyphen { index, offset });
            }
            if label.last() == Some(&b'-') {
                return Err(Error::LabelHyphen {
                    index,
                    offset: offset + label.len() - 1,
                });
            }
            for (relative, (&value, dst)) in label.iter().zip(&mut output).enumerate() {
                if let Err(value) = dst.try_lower::<LABEL>(value) {
                    return Err(Error::LabelCharacter {
                        index,
                        offset: offset + relative,
                        value,
                    });
                }
            }
            offset += label.len();
        }
    }
    Ok(Name {
        bytes: bytes.finish(),
    })
}
