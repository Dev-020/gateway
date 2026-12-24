//! Verifies per-process private memory accounting inside nested Windows job objects (#040).
//!
//! Kept in its own test binary so no other test process shares this binary's job object.

#![cfg(windows)]

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};

use gateway::supervisor::job::{self, JobGuard};

const FAKE_AGENT_BIN: &str = env!("CARGO_BIN_EXE_fake-agent");
const COMMIT_MB: u64 = 128;
const COMMIT_BYTES: u64 = COMMIT_MB * 1024 * 1024;

struct Cleanup {
    job: JobGuard,
    children: Vec<Child>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        self.job.terminate();
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[test]
fn memory_counts_each_process_once_in_nested_job() {
    job::ensure_process_job_object();

    let nested_job = JobGuard::new_kill_on_close().expect("create nested job");
    let mut cleanup = Cleanup {
        job: nested_job,
        children: Vec::new(),
    };

    let mut big = Command::new(FAKE_AGENT_BIN)
        .args(["--commit-mb", &COMMIT_MB.to_string()])
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn big child");
    cleanup
        .job
        .assign_pid(big.id())
        .expect("assign big child to nested job");
    let big_stdout = big.stdout.take().expect("big child stdout");
    cleanup.children.push(big);

    let small = Command::new(FAKE_AGENT_BIN)
        .args(["--sleep", "3600"])
        .spawn()
        .expect("spawn small child");
    let small_pid = small.id();
    cleanup
        .job
        .assign_pid(small_pid)
        .expect("assign small child to nested job");
    cleanup.children.push(small);

    // Wait until the big child has committed all requested pages.
    let mut line = String::new();
    BufReader::new(big_stdout)
        .read_line(&mut line)
        .expect("read ready line from big child");
    assert_eq!(line.trim(), "ready");

    let own = job::own_private_bytes().expect("own_private_bytes");
    let (child_count, children_total) = job::child_processes_memory().expect("child_processes_memory");
    let small_bytes = job::process_private_bytes(small_pid).expect("small child private bytes");

    let own_limit = COMMIT_BYTES / 4;
    let total_upper = COMMIT_BYTES * 3 / 2;
    let small_limit = COMMIT_BYTES / 2;

    assert!(
        own < own_limit,
        "own_private_bytes ({own} B) should be far below child commit ({COMMIT_BYTES} B)"
    );
    assert!(
        child_count >= 2,
        "expected at least 2 child processes in the job, got {child_count}"
    );
    assert!(
        children_total >= COMMIT_BYTES && children_total < total_upper,
        "child_processes_memory total ({children_total} B) should be in [{COMMIT_BYTES}, {total_upper})"
    );
    assert!(
        small_bytes < small_limit,
        "small child private bytes ({small_bytes} B) should not include the big child ({COMMIT_BYTES} B)"
    );
}
