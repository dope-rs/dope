use std::{
    io::{self, Read as _},
    process, time,
};

pub struct Child {
    command: process::Command,
    limit: time::Duration,
}

impl From<process::Command> for Child {
    fn from(command: process::Command) -> Self {
        let limit = time::Duration::from_secs(60);
        Self { command, limit }
    }
}

impl Child {
    /// select an ignored test of this executable by its exact name
    pub fn new(name: &str) -> Self {
        use std::env::current_exe;
        let mut command = process::Command::new(current_exe().expect("this test"));
        command.args(["--exact", name, "--ignored"]);
        command.stdin(process::Stdio::null());
        Self::from(command)
    }

    pub fn stdin(mut self, input: impl Into<process::Stdio>) -> Self {
        self.command.stdin(input);
        self
    }

    pub fn within(self, limit: time::Duration) -> Self {
        Self { limit, ..self }
    }

    #[track_caller]
    pub fn lives(self) {
        let output = self.output();
        let ran = output.stdout.starts_with(b"\nrunning 1 test\n");
        assert!(ran && output.status.success(), "{output:?}");
    }

    /// require exit code 70 and exactly `kernel {cause}\n` on stderr
    #[track_caller]
    pub fn dies(self, cause: &str) {
        let output = self.output();
        let told = output.stderr == format!("kernel {cause}\n").as_bytes();
        assert!(told && output.status.code() == Some(70), "{output:?}");
    }

    #[track_caller]
    pub fn output(mut self) -> process::Output {
        use std::{thread::scope, time::Instant};
        let begin = Instant::now();
        self.command.stdout(process::Stdio::piped());
        self.command.stderr(process::Stdio::piped());
        let mut child = self.command.spawn().expect("child");
        let (stdout, stderr) = (child.stdout.take(), child.stderr.take());
        scope(|scope| {
            let stdout = scope.spawn(|| read(stdout));
            let stderr = scope.spawn(|| read(stderr));
            let status = loop {
                use std::thread::sleep;
                if let Some(status) = child.try_wait().expect("status") {
                    break status;
                }
                if begin.elapsed() > self.limit {
                    child.kill().expect("kill");
                }
                sleep(time::Duration::from_millis(1));
            };
            process::Output {
                status,
                stdout: stdout.join().expect("stdout"),
                stderr: stderr.join().expect("stderr"),
            }
        })
    }
}

fn read(pipe: Option<impl io::Read>) -> Vec<u8> {
    const MOST: u64 = 1 << 20;
    let mut bytes = Vec::new();
    if let Some(pipe) = pipe {
        pipe.take(MOST).read_to_end(&mut bytes).expect("read");
    }
    bytes
}
