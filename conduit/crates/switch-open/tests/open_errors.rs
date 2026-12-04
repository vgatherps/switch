//! Consolidated error-path integration test for `switch_open::open`.
//!
//! Exercises pre-EAL CPU affinity rejection (when the environment exposes >= 2 CPUs),
//! `Stack::new` failure returning the open `Port` for clean close, and duplicate EAL init rejection.

mod common;

use dpdk_smoltcp::smoltcp::time::Instant;
use dpdk_smoltcp::StackError;
use switch_dpdk_sys::AffinityError;
use switch_open::{open, OpenError};

fn check_unpinned_when_multi_cpu() {
    let mut saved: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&saved), &mut saved) },
        0
    );
    let mut allowed: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::sched_getaffinity(1, std::mem::size_of_val(&allowed), &mut allowed) },
        0
    );
    let cpus: Vec<_> = (0..libc::CPU_SETSIZE as usize)
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &allowed) })
        .collect();
    if cpus.len() < 2 {
        return;
    }

    let mut widened: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    for &cpu in &cpus[..2] {
        unsafe { libc::CPU_SET(cpu, &mut widened) };
    }
    assert_eq!(
        unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&widened), &widened) },
        0
    );

    let config = common::config("net_tap_open_unpin", "cdopen_unpin", common::EXPLICIT_NONE, false);
    let result = unsafe { open(&config, &common::sizing(), None, &mut || Instant::ZERO) };
    // Always restore single-CPU affinity before asserting or initializing EAL.
    assert_eq!(
        unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&saved), &saved) },
        0
    );
    match result {
        Err(OpenError::NotPinned(AffinityError::NotOne { allowed })) => assert_eq!(allowed, 2),
        Err(other) => panic!("unexpected error: {other:?}"),
        Ok(_) => panic!("open unexpectedly accepted two allowed CPUs"),
    }
}

#[switch_test_support::pinned_test]
fn open_error_paths_unpinned_stack_failure_and_reinit() {
    // 1. Pre-EAL unpinned CPU check (runs whenever container has >= 2 CPUs).
    check_unpinned_when_multi_cpu();

    // 2. Stack::new failure returns the opened Port so the caller can close it cleanly.
    let config = common::config("net_tap_open_err", "cdopen_err", common::EXPLICIT_NONE, false);
    let mut sizing = common::sizing();
    sizing.max_sockets = 0;
    let error = match unsafe { open(&config, &sizing, None, &mut || Instant::ZERO) } {
        Err(error) => error,
        Ok(_) => panic!("open unexpectedly accepted zero max_sockets"),
    };
    let OpenError::Stack { port, error } = error else {
        panic!("unexpected error: {error:?}");
    };
    assert_eq!(error, StackError::InvalidConfig("max_sockets must be positive"));
    port.try_close().unwrap();

    // 3. Second open in the same process fails cleanly at Eal::init.
    let error = match unsafe { open(&config, &common::sizing(), None, &mut || Instant::ZERO) } {
        Err(error) => error,
        Ok(_) => panic!("second open in same process unexpectedly succeeded"),
    };
    assert!(
        matches!(error, OpenError::Eal(_)),
        "expected OpenError::Eal on second open, got {error:?}"
    );
}
