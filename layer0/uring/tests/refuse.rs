use dope_sys::ring;

/// makes every later io_uring_setup of this thread fail with this errno
fn filter(number: i32) {
    use libc::{
        BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET, BPF_W, SECCOMP_RET_ALLOW,
        SECCOMP_RET_ERRNO, SYS_io_uring_setup, sock_filter, sock_fprog,
    };
    let step = |code: u32, jf, k| sock_filter {
        code: code as u16,
        jt: 0,
        jf,
        k,
    };
    let mut code = [
        step(BPF_LD | BPF_W | BPF_ABS, 0, 0),
        step(BPF_JMP | BPF_JEQ | BPF_K, 1, SYS_io_uring_setup as u32),
        step(BPF_RET | BPF_K, 0, SECCOMP_RET_ERRNO | number as u32),
        step(BPF_RET | BPF_K, 0, SECCOMP_RET_ALLOW),
    ];
    let program = sock_fprog {
        len: code.len() as u16,
        filter: code.as_mut_ptr(),
    };
    // SAFETY: a program and its record that live through the call
    unsafe {
        use libc::{PR_SET_NO_NEW_PRIVS, PR_SET_SECCOMP, SECCOMP_MODE_FILTER, prctl};
        assert_eq!(prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), 0);
        assert_eq!(
            prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &raw const program),
            0
        );
    }
}

fn open() -> Option<ring::Refuse> {
    use dope_sys::ring::{Depth, Plan, raw::Port};
    use native::Engine;
    use std::num::NonZeroU32;
    let plan = Plan {
        entries: Depth::fixed::<8>(),
        returns: Depth::fixed::<16>(),
        files: NonZeroU32::MIN,
    };
    Port::<Engine>::open(&plan).err()
}

/// each errno becomes a case, and each case a sentence with advice
#[test]
fn words() {
    use dope_sys::kernel::Error;
    use libc::{EINVAL, EMFILE, ENOMEM, ENOSYS, EPERM};
    let refused = [
        (
            EPERM,
            ring::Refuse::Barred,
            "there is no io_uring for this process: ",
        ),
        (
            ENOMEM,
            ring::Refuse::Locked,
            "this user has reached the limit on locked memory",
        ),
        (
            ENOSYS,
            ring::Refuse::Barred,
            "there is no io_uring for this process: ",
        ),
        (
            EINVAL,
            ring::Refuse::Old,
            "Linux 6.17 or newer is needed, this is ",
        ),
        (
            EMFILE,
            ring::Refuse::Failed(Error::EMFILE),
            "Too many open files (os error 24)",
        ),
    ];
    assert_eq!(open(), None);
    for (number, word, text) in refused {
        filter(number);
        assert_eq!(open(), Some(word), "{number}");
        let said = word.to_string();
        assert!(said.starts_with(text) && !said.contains("{"), "{said}");
    }
}

/// started by `bare` where something is missing
#[test]
#[ignore = "a child"]
fn lacks() {
    println!("{}", open().expect("a refusal"));
}

/// without `/proc`, and with memory limits of cgroup v1
#[test]
fn bare() {
    use std::{fs::write, path::Path};
    let run = |script: &str| {
        use std::{env::current_exe, process::Command};
        let space = ["--map-root-user", "--mount", "sh", "-c", script, "sh"];
        let mut command = Command::new("unshare");
        command
            .args(space)
            .arg(current_exe().expect("this program"));
        command.args(["--exact", "lacks", "--ignored", "--nocapture"]);
        command.output().expect("unshare")
    };
    // some systems let nobody but root have mounts of its own
    if !run("mount -t tmpfs none /proc").status.success() {
        return;
    }
    let groups = Path::new(env!("CARGO_TARGET_TMPDIR")).join("groups");
    write(&groups, "9:cpu,memory:/x\n1:name=systemd:/x\n0::/x\n").expect("groups");
    let first = format!("mount --bind {} /proc/$$/cgroup", groups.display());
    let cases = [
        ("mount -t tmpfs none /proc", "/proc/meminfo is needed: "),
        (&first, "cgroup v1 limits the memory of this process, "),
    ];
    for (missing, why) in cases {
        let done = run(&format!("{missing} && exec \"$@\""));
        let text = String::from_utf8_lossy(&done.stdout);
        assert!(text.contains(why), "{done:?}");
    }
}
