//! The numbers of the system for the errors that have one. By hand, as this crate has no dependency; `gatotkaca-snap-core/tests/reactor/errors.rs` compares them
//! with those of `libc` and `windows-sys`.

/// What a system calls these errors.
pub(super) struct Errno {
    /// It would have to wait.
    pub(super) again: i32,
    /// It does not know this family of addresses.
    pub(super) family: i32,
    /// A name is too long.
    pub(super) name: i32,
}

/// Those of the system at hand. `None` where they were not looked up: the error has only its kind there.
pub(super) const ERRNO: Option<Errno> = if cfg!(windows) {
    Some(Errno { again: 10035, family: 10047, name: 10063 })
} else if cfg!(any(target_vendor = "apple", target_os = "freebsd", target_os = "dragonfly", target_os = "openbsd", target_os = "netbsd")) {
    Some(Errno { again: 35, family: 47, name: 63 })
} else if cfg!(all(
    any(target_os = "linux", target_os = "android"),
    // Linux has other numbers on some processors, such as MIPS.
    any(target_arch = "x86", target_arch = "x86_64", target_arch = "arm", target_arch = "aarch64", target_arch = "riscv64")
)) {
    Some(Errno { again: 11, family: 97, name: 36 })
} else {
    None
};
