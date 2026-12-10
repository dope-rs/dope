use std::{mem, ptr};

use dope_sys::io::{reactor::complete, socket};
use o3::{base::marker::ThreadBound, buffer::bytes::Prefix};

use crate::reactor::{
    op::{self, buffers, controls, messages, sockets},
    ring,
    sq::{self, Flags},
};

#[derive(Clone, Debug)]
#[repr(transparent)]
pub struct Entry(Fields, ThreadBound);

#[derive(Clone, Debug, Default)]
#[repr(C)]
pub(crate) struct Command {
    pub(super) opcode: u8,
    pub(super) flags: u8,
    pub(crate) priority: u16,
    pub(super) fd: i32,
    pub(crate) offset: [u8; 8],
    pub(crate) address: u64,
    pub(crate) length: u32,
    pub(crate) options: u32,
}

#[derive(Clone, Debug, Default)]
#[repr(C, align(8))]
pub(crate) struct Fields {
    pub(crate) command: Command,
    user_data: u64,
    pub(crate) group: u16,
    personality: u16,
    pub(crate) index: u32,
    pub(crate) address3: u64,
    padding: u64,
}

impl Entry {
    pub(crate) const NOP: op::Code = op::Code::new(ring::ffi::NOP);

    pub(crate) fn new(opcode: op::Code, fd: sq::Descriptor) -> Self {
        let (fd, flags) = fd.encode();
        Self(
            Fields {
                command: Command {
                    opcode: opcode.raw(),
                    flags,
                    fd,
                    ..Command::default()
                },
                ..Fields::default()
            },
            ThreadBound::NEW,
        )
    }

    pub(super) fn file<T: complete::raw::Token>(
        &mut self,
        opcode: op::Code,
        fd: i32,
        flags: Flags,
        token: T,
        mut command: Command,
    ) {
        command.opcode = opcode.raw();
        command.flags = flags.raw();
        command.fd = fd;
        self.0 = Fields {
            command,
            user_data: ring::ffi::encode_token(token),
            ..Fields::default()
        };
    }

    pub(super) fn send<T: complete::raw::Token>(
        &mut self,
        fd: sq::Descriptor,
        input: Prefix<'_, { i32::MAX as usize }>,
        token: T,
    ) {
        let bytes = input.as_slice();
        let (fd, flags) = fd.encode();
        self.0 = Fields {
            command: Command {
                address: bytes.as_ptr() as u64,
                length: bytes.len() as u32,
                options: libc::MSG_NOSIGNAL.unsigned_abs(),
                opcode: buffers::SEND.raw(),
                flags,
                fd,
                ..Command::default()
            },
            user_data: ring::ffi::encode_token(token),
            ..Fields::default()
        };
    }

    pub(super) fn cancel<const ALL: bool, T: complete::raw::Token>(
        &mut self,
        target: T,
        complete: T,
    ) {
        self.0 = Fields {
            command: Command {
                opcode: controls::CANCEL.raw(),
                flags: Flags::SKIP_SUCCESS.raw(),
                fd: -1,
                address: ring::ffi::encode_token(target),
                options: u32::from(ALL),
                ..Command::default()
            },
            user_data: ring::ffi::encode_token(complete),
            ..Fields::default()
        };
    }

    pub(crate) fn fields(&mut self) -> &mut Fields {
        &mut self.0
    }

    pub(crate) fn flags(mut self, flags: Flags) -> Self {
        self.0.command.flags |= flags.raw();
        self
    }

    pub(crate) fn user_data<T: complete::raw::Token>(self, token: T) -> sq::Owned<T> {
        sq::Owned::new(self.with_token(token))
    }

    pub(crate) fn bind<'a, T: complete::raw::Token>(self, token: T) -> sq::Submit<'a, T> {
        sq::Submit::new(self.with_token(token))
    }

    pub(super) fn with_token<T: complete::raw::Token>(mut self, token: T) -> Self {
        self.0.user_data = ring::ffi::encode_token(token);
        self
    }

    pub(crate) fn socket(slot: sq::Fixed, domain: socket::Domain) -> Self {
        let mut entry = Self::new(sockets::CREATE, sq::Descriptor::File(domain.raw()));
        let fields = entry.fields();
        fields.command.offset = (libc::SOCK_STREAM as u64).to_ne_bytes();
        fields.index = slot.encode();
        entry
    }

    pub(crate) fn recv<const GROUP: u16>(file: sq::Descriptor) -> Self {
        use crate::reactor::ring::ffi;

        let mut entry = Self::new(buffers::RECEIVE, file).flags(sq::Flags::BUFFER_SELECT);
        let fields = entry.fields();
        fields.command.priority = ffi::RECEIVE_MULTISHOT;
        fields.group = GROUP;
        entry
    }

    pub(crate) fn recv_msg<const GROUP: u16>(datagram: sq::Fixed) -> Self {
        use crate::reactor::ring::ffi;

        let mut entry = Self::new(messages::RECEIVE, sq::Descriptor::Fixed(datagram))
            .flags(sq::Flags::BUFFER_SELECT);
        let fields = entry.fields();
        fields.command.address = ptr::from_ref(op::RECEIVE_HEADER) as u64;
        fields.command.length = 1;
        fields.group = GROUP;
        fields.command.priority = ffi::RECEIVE_MULTISHOT;
        entry
    }
}

const _: () = {
    assert!(mem::size_of::<Command>() == 32);
    assert!(mem::align_of::<Command>() == 8);
    assert!(mem::offset_of!(Fields, command) == 0);
    assert!(mem::size_of::<Entry>() == 64);
    assert!(mem::align_of::<Entry>() == 8);
    assert!(mem::offset_of!(Fields, command.opcode) == 0);
    assert!(mem::offset_of!(Fields, command.flags) == 1);
    assert!(mem::offset_of!(Fields, command.priority) == 2);
    assert!(mem::offset_of!(Fields, command.fd) == 4);
    assert!(mem::offset_of!(Fields, command.offset) == 8);
    assert!(mem::offset_of!(Fields, command.address) == 16);
    assert!(mem::offset_of!(Fields, command.length) == 24);
    assert!(mem::offset_of!(Fields, command.options) == 28);
    assert!(mem::offset_of!(Fields, user_data) == 32);
    assert!(mem::offset_of!(Fields, group) == 40);
    assert!(mem::offset_of!(Fields, personality) == 42);
    assert!(mem::offset_of!(Fields, index) == 44);
    assert!(mem::offset_of!(Fields, address3) == 48);
    assert!(mem::offset_of!(Fields, padding) == 56);
};
