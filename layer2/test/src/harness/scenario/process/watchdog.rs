use clap::{Command, arg, value_parser};
use std::{env, io, io::Write, num::NonZero, os::unix::process::ExitStatusExt, process};

pub struct Watchdog {
    child: bool,
    list: bool,
    selected: bool,
}

#[derive(Debug)]
pub enum Error {
    Process(io::Error),
    Status(process::Output),
}

impl Watchdog {
    fn parse(name: &str) -> Self {
        let args = Command::new("dope-test")
            .arg(arg!(--child).exclusive(true))
            .arg(arg!(--list))
            .arg(arg!(--exact))
            .arg(arg!(--"test-threads" <TEST_THREADS>).value_parser(value_parser!(NonZero<usize>)))
            .arg(arg!(filters: [FILTERS] ...))
            .get_matches();
        let exact = args.get_flag("exact");
        let selected = args.get_many::<String>("filters").is_none_or(|mut terms| {
            terms.any(|term| {
                if exact {
                    name == term
                } else {
                    name.contains(term)
                }
            })
        });
        Self {
            child: args.get_flag("child"),
            list: args.get_flag("list"),
            selected,
        }
    }

    pub fn try_child(name: &str) -> Result<bool, Error> {
        let cli = Self::parse(name);
        if cli.child {
            return Ok(true);
        }
        if !cli.selected {
            return Ok(false);
        }
        if cli.list {
            writeln!(io::stdout(), "{name}: test").map_err(Error::Process)?;
            return Ok(false);
        }
        let program = env::current_exe().map_err(Error::Process)?;
        let output = process::Command::new(program)
            .arg("--child")
            .output()
            .map_err(Error::Process)?;
        match output.status.signal() {
            Some(libc::SIGKILL) => Ok(false),
            _ => Err(Error::Status(output)),
        }
    }
}
