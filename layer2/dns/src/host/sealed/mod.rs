pub(super) mod name;

use o3::buffer::storage::inline;

use crate::host::{Error, Name};

const MAX_PRESENTATION_LEN: usize = 253;
const MIN_PRESENTATION_LEN: usize = 1;
const MAX_LABEL_LEN: usize = 63;
const MIN_LABEL_LEN: usize = 1;

fn assemble<'a>(total: usize, labels: impl Iterator<Item = &'a [u8]>) -> Result<Name, Error> {
    if total < MIN_PRESENTATION_LEN {
        return Err(Error::NameLength {
            actual: total,
            minimum: MIN_PRESENTATION_LEN,
            maximum: MAX_PRESENTATION_LEN,
        });
    }
    let mut bytes = inline::Bytes::new();
    let mut append = match bytes.try_reserve(total) {
        Ok(append) => append,
        Err(error) => return Err(Error::Capacity(error)),
    };
    let mut output = append.as_mut().iter_mut();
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
                *dot = b'.';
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
            if !(value.is_ascii_alphanumeric() || value == b'-' || value == b'_') {
                return Err(Error::LabelCharacter {
                    index,
                    offset: offset + relative,
                    value,
                });
            }
            *dst = value.to_ascii_lowercase();
        }
        offset += label.len();
    }
    append.commit();
    Ok(Name { bytes })
}
