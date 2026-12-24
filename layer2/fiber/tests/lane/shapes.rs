use crate::lane;
use dope_fiber::ask;
use dope_manifold::{desk, io};

fn text(bytes: &[u8]) -> &str {
    use std::str::from_utf8;
    from_utf8(bytes).expect("text")
}

pub struct Byte;

impl<U: desk::Pool<Reply = u8, Fault = desk::Miss>> ask::Shape<U> for Byte {
    type Up = ask::Bare;
    type View<'l> = u8;
    type Owned = u8;
    type Error = lane::Bad;

    fn view(reply: u8, _: &[u8]) -> Result<u8, lane::Bad> {
        Ok(reply)
    }

    fn to_owned(reply: u8) -> Result<u8, lane::Bad> {
        Ok(reply)
    }
}

pub struct Bytes;

impl<U: desk::Pool<Reply = u8, Fault = desk::Miss>> ask::Shape<U> for Bytes {
    type Up = ask::Bare;
    type View<'l> = &'l [u8];
    type Owned = Vec<u8>;
    type Error = lane::Bad;

    fn view(_: u8, bytes: &[u8]) -> Result<&[u8], lane::Bad> {
        Ok(bytes)
    }

    fn to_owned(bytes: &[u8]) -> Result<Vec<u8>, lane::Bad> {
        Ok(bytes.to_vec())
    }
}

pub struct Text;

impl<U: desk::Pool<Reply = u8, Fault = desk::Miss>> ask::Shape<U> for Text {
    type Up = ask::Bare;
    type View<'l> = &'l str;
    type Owned = String;
    type Error = lane::Bad;

    fn view(_: u8, bytes: &[u8]) -> Result<&str, lane::Bad> {
        Ok(text(bytes))
    }

    fn to_owned(text: &str) -> Result<String, lane::Bad> {
        Ok(text.to_owned())
    }
}

pub struct Change(pub bool);

impl ask::Shape<lane::Users> for Change {
    type Up = ask::Bare;
    type View<'l> = String;
    type Owned = String;
    type Error = lane::Bad;

    fn view(_: u8, bytes: &[u8]) -> Result<String, lane::Bad> {
        Ok(text(bytes).to_owned())
    }

    fn to_owned(text: String) -> Result<String, lane::Bad> {
        Ok(text)
    }

    fn is_kept(&self) -> bool {
        self.0
    }

    fn open(&self, why: Option<desk::Miss>) -> lane::Bad {
        lane::Bad::Open(why)
    }
}

pub struct Lines;
pub struct View<'l>(pub &'l str);

impl<U: desk::Pool<Reply = u8, Fault = desk::Miss>> ask::Shape<U> for Lines {
    type Up = ask::Bare;
    type View<'l> = View<'l>;
    type Owned = Vec<String>;
    type Error = lane::Bad;

    fn view(count: u8, bytes: &[u8]) -> Result<View<'_>, lane::Bad> {
        let text = text(bytes);
        assert_eq!(text.lines().count(), count.into());
        Ok(View(text))
    }

    fn to_owned(view: View<'_>) -> Result<Vec<String>, lane::Bad> {
        Ok(view.0.lines().map(String::from).collect())
    }
}

pub struct Noted(pub &'static str);

impl ask::Note<lane::Bad> for Noted {
    fn note(
        &self,
        from: usize,
        sheet: &mut io::Space<'_, io::Apart>,
    ) -> Result<Option<usize>, lane::Bad> {
        let rest = &self.0.as_bytes()[from..];
        let count = sheet.left().min(rest.len());
        sheet.put(&rest[..count]).map_err(|_| lane::Bad::Note)?;
        Ok((count != rest.len()).then_some(from + count))
    }
}

impl ask::Shape<lane::Users> for Noted {
    type Up = ask::Noted;
    type View<'l> = &'l str;
    type Owned = String;
    type Error = lane::Bad;

    fn view(_: u8, bytes: &[u8]) -> Result<&str, lane::Bad> {
        Ok(text(bytes))
    }

    fn to_owned(text: &str) -> Result<String, lane::Bad> {
        Ok(text.to_owned())
    }

    fn again(&mut self) {
        self.0 = "again";
    }
}
