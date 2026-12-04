use dpdk_smoltcp::{os_random_seed, Eal, EalError};
use switch_dpdk_sys::{switch_lcore_id, EALREADY, EINVAL};

#[test]
fn explicit_argv_initializes_once_and_drop_retains_main_lcore() {
    assert!(matches!(Eal::init(&[]), Err(EalError::EmptyArguments)));
    assert!(matches!(
        Eal::init(&["switch\0invalid"]),
        Err(EalError::InteriorNul { argument: 0, position: 6 })
    ));
    assert!(matches!(
        Eal::init(&["switch", "--no-huge\0invalid"]),
        Err(EalError::InteriorNul { argument: 1, position: 9 })
    ));

    let cpu = switch_dpdk_sys::only_allowed_cpu().unwrap_or_else(|error| panic!("{error}"));
    let lcores = format!("--lcores=7@{cpu}");
    let args = [
        "switch-eal-setup",
        "--no-pci",
        "--no-huge",
        "--no-shconf",
        "--no-telemetry",
        lcores.as_str(),
        "--main-lcore=7",
        "--",
        "application-argument",
    ];
    let eal = Eal::init(&args).expect("explicit test EAL argv must initialize");
    assert_eq!(eal.owner_lcore_id(), 7);
    assert_eq!(unsafe { switch_lcore_id() }, eal.owner_lcore_id());

    #[allow(clippy::drop_non_drop)]
    drop(eal);
    assert_eq!(unsafe { switch_lcore_id() }, 7);
    assert!(matches!(
        Eal::init(&args),
        Err(EalError::Initialization { return_code: -1, errno }) if errno == EALREADY as i32
    ));
}

#[test]
fn conflicting_recognized_options_return_dpdk_error() {
    if std::env::var_os("SWITCH_EAL_CONFLICT_CHILD").is_some() {
        // Both core-selection options parse; their conflict returns before EAL setup.
        assert!(matches!(
            Eal::init(&["switch-eal-error", "-l", "0", "-c", "1"]),
            Err(EalError::Initialization { return_code: -1, errno }) if errno == EINVAL as i32
        ));
        return;
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .env("SWITCH_EAL_CONFLICT_CHILD", "1")
        .args(["--exact", "conflicting_recognized_options_return_dpdk_error", "--nocapture"])
        .status()
        .expect("spawn eal_init child");
    assert!(status.success(), "conflicting EAL option child failed: {status}");
}

#[test]
fn os_random_seed_returns_eight_bytes_of_fresh_entropy() {
    let first = os_random_seed().expect("read /dev/urandom");
    let second = os_random_seed().expect("read /dev/urandom again");
    assert_eq!(std::mem::size_of_val(&first), 8);
    assert_ne!(first, second);
}
