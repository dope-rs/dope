use crate::wire;
use dope_manifold::io;

pub(super) fn body(question: &wire::Question) -> (impl Iterator<Item = (u8, &[u8])>, [u8; 5]) {
    let name = question.name.as_str().as_bytes();
    let labels = name.split(|&b| b == b'.').map(|run| (run.len() as u8, run));
    (labels, [0, 0, question.kind as u8, 0, 1])
}

pub(crate) fn write<B>(
    question: &wire::Question,
    tag: u8,
    space: &mut io::Space<'_, B>,
) -> Result<(), io::Stall<B>> {
    use crate::wire::HEAD;
    let len = HEAD + question.name.as_str().len() + 2 + 4;
    let out = space.cut(2 + len)?;
    let [high, low] = (len as u16).to_be_bytes();
    let (head, mut rest) = out.split_at_mut(2 + HEAD);
    head.copy_from_slice(&[high, low, 0, tag, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0]);
    let (labels, tail) = body(question);
    for (count, label) in labels {
        let (run, next) = rest.split_at_mut(1 + label.len());
        run[0] = count;
        run[1..].copy_from_slice(label);
        rest = next;
    }
    rest.copy_from_slice(&tail);
    Ok(())
}
