//! A real slow disk for the `chaos_slow_disk` scenario: an ext4 filesystem on
//! a device-mapper `delay` target over a loop device, so every read and write
//! (and every fsync's flush) the node issues really takes `delay_ms` longer in
//! the kernel. The delay is switchable on the live mount (`dmsetup suspend`,
//! `reload`, `resume`), so the scenario injects and heals it mid-run.
//!
//! Needs `CAP_SYS_ADMIN`, the `dm_delay` kernel module, `dmsetup`, `losetup`
//! and `mkfs.ext4`; every step runs through `sudo -n` when not root.
//! [`DelayedDisk::probe`] reports why a runner cannot, for a clean skip.
#![allow(dead_code, reason = "used by the chaos target, not the soak target")]

use std::path::{Path, PathBuf};

use super::diskfull::privileged_output as run;

fn run_ok(prog: &str, args: &[&str]) -> Result<(), String> {
    run(prog, args).map(|_| ())
}

/// An ext4 mount on `loop -> dm-delay`; torn down on drop.
pub struct DelayedDisk {
    mount: PathBuf,
    dm_name: String,
    loop_dev: String,
    backing: PathBuf,
    sectors: u64,
    delay_ms: u64,
}

impl DelayedDisk {
    /// Create a `size_mb` MiB device (sparse backing file at `backing`),
    /// delay 0 ms, formatted and mounted at `mount`.
    pub fn create(name: &str, backing: &Path, mount: &Path, size_mb: u64) -> Result<Self, String> {
        std::fs::create_dir_all(mount).map_err(|e| format!("mkdir {}: {e}", mount.display()))?;
        let f = std::fs::File::create(backing)
            .map_err(|e| format!("create {}: {e}", backing.display()))?;
        f.set_len(size_mb * 1024 * 1024)
            .map_err(|e| format!("size {}: {e}", backing.display()))?;
        drop(f);
        let loop_dev = run("losetup", &["--find", "--show", &backing.to_string_lossy()])?;
        let d = Self {
            mount: mount.to_path_buf(),
            dm_name: name.to_owned(),
            loop_dev,
            backing: backing.to_path_buf(),
            sectors: size_mb * 1024 * 1024 / 512,
            delay_ms: 0,
        };
        // From here a failure drops `d`, which undoes whatever was built.
        run_ok("dmsetup", &["create", name, "--table", &d.table(0)])?;
        let dev = d.dm_dev();
        // No journal-heavy extras: a plain ext4, lazy init off so mkfs does
        // not keep writing in the background.
        run_ok(
            "mkfs.ext4",
            &[
                "-q",
                "-F",
                "-E",
                "lazy_itable_init=0,lazy_journal_init=0",
                &dev,
            ],
        )?;
        run_ok("mount", &[&dev, &mount.to_string_lossy()])?;
        // The node runs as the test user, not root (like the tmpfs mount).
        run_ok("chmod", &["1777", &mount.to_string_lossy()])?;
        Ok(d)
    }

    /// `Ok(())` when a delayed disk can be built here (a 16 MiB one is made
    /// under `scratch` and torn down), else the reason, for a clean skip.
    pub fn probe(scratch: &Path) -> Result<(), String> {
        let mut d = Self::create(
            "animus-chaos-probe",
            &scratch.join("probe.img"),
            &scratch.join("probe-mnt"),
            16,
        )?;
        d.set_delay_ms(5)?;
        drop(d);
        Ok(())
    }

    fn dm_dev(&self) -> String {
        format!("/dev/mapper/{}", self.dm_name)
    }

    fn table(&self, ms: u64) -> String {
        // `delay <dev> <offset> <ms>`: reads, writes and flushes alike.
        format!("0 {} delay {} 0 {ms}", self.sectors, self.loop_dev)
    }

    pub fn path(&self) -> &Path {
        &self.mount
    }

    pub fn delay_ms(&self) -> u64 {
        self.delay_ms
    }

    /// Change the delay on the live device. Suspend (without freezing the
    /// filesystem, so the node's own IO just queues), swap the table, resume.
    pub fn set_delay_ms(&mut self, ms: u64) -> Result<(), String> {
        let n = self.dm_name.clone();
        let n = &n;
        run_ok("dmsetup", &["suspend", "--nolockfs", n])?;
        let swapped = run_ok("dmsetup", &["reload", n, "--table", &self.table(ms)]);
        // Always resume, or the node's IO would hang for good.
        let resumed = run_ok("dmsetup", &["resume", n]);
        swapped.and(resumed)?;
        self.delay_ms = ms;
        Ok(())
    }
}

impl Drop for DelayedDisk {
    fn drop(&mut self) {
        let m = self.mount.to_string_lossy().into_owned();
        // Remove the delay first so a node still flushing does not stall the
        // teardown, then unmount (lazily if something still holds it).
        if self.delay_ms != 0 {
            let _ = self.set_delay_ms(0);
        }
        if run_ok("umount", &[&m]).is_err() {
            let _ = run_ok("umount", &["-l", &m]);
        }
        let dev = self.dm_name.clone();
        if run_ok("dmsetup", &["remove", &dev]).is_err() {
            let _ = run_ok("dmsetup", &["remove", "--retry", "--force", &dev]);
        }
        if !self.loop_dev.is_empty() {
            let _ = run_ok("losetup", &["-d", &self.loop_dev]);
        }
        let _ = std::fs::remove_file(&self.backing);
    }
}
