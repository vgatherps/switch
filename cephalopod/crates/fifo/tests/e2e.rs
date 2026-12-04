#![cfg(target_os = "linux")]

use std::hint::spin_loop;
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use ceph_fifo::Fifo;
use ceph_ring::proto::{Control, Retire, pack};
use ceph_ring::{Config, PushError, Reader, Writer};

const CHILD_ENV: &str = "CEPH_E2E_CHILD";
const CHILDREN: usize = 4;
const COUNT: u64 = 2_000;

fn allowed_cpus() -> Vec<usize> {
    // SAFETY: plain syscall into a zeroed cpu_set_t.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        assert_eq!(
            libc::sched_getaffinity(0, size_of::<libc::cpu_set_t>(), &mut set),
            0
        );
        (0..libc::CPU_SETSIZE as usize)
            .filter(|&cpu| libc::CPU_ISSET(cpu, &set))
            .collect()
    }
}

fn pin(cpu: usize) {
    // SAFETY: plain syscall on the calling thread.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        assert_eq!(
            libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set),
            0
        );
    }
}

fn pattern(index: usize, seq: u64) -> Vec<u8> {
    let mut payload = (index as u64).to_le_bytes().to_vec();
    payload.extend((0..seq % 200).map(|j| (index as u64 * 31 + seq + j) as u8));
    payload
}

fn run_child(spec: &str) {
    // SAFETY: prctl with integer arguments only; the child dies if the test process dies.
    unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) };
    let [path, index, stream, count] = spec.split(' ').collect::<Vec<_>>()[..] else {
        panic!("{spec}")
    };
    let index: usize = index.parse().unwrap();
    let stream: u64 = stream.parse().unwrap();
    let count: u64 = count.parse().unwrap();
    let cpus = allowed_cpus();
    assert!(cpus.len() >= 2, "test requires at least two allowed CPUs");
    let cpus = &cpus[..2];
    let mut cpu = index % cpus.len();
    pin(cpus[cpu]);
    let writer = Writer::attach(path).unwrap();
    let mut seq = 0;
    while seq < count {
        match writer.try_push(&pattern(index, seq), stream, seq) {
            Ok(()) => {
                seq += 1;
                if seq % 97 == 0 {
                    cpu ^= 1;
                    pin(cpus[cpu]);
                }
            }
            Err(PushError::Full) => spin_loop(),
            Err(PushError::TooLarge) => panic!("payload too large"),
        }
    }
    loop {
        match writer.try_finish(stream, count) {
            Ok(()) => break,
            Err(PushError::Full) => spin_loop(),
            Err(PushError::TooLarge) => unreachable!(),
        }
    }
}

fn take(
    fifo: &mut Fifo,
    seen: &mut [Vec<u64>],
    streams: &mut [Option<u64>],
    ended: &mut [bool],
) -> bool {
    let Some(message) = fifo.next_message() else {
        return false;
    };
    if message.end() {
        let index = streams
            .iter()
            .position(|stream| *stream == Some(message.stream()))
            .expect("end-of-stream record must follow the stream's data");
        assert_eq!(message.seq(), seen[index].len() as u64, "child {index}");
        assert!(message.payload().is_empty(), "child {index}");
        assert!(!ended[index], "child {index} ended twice");
        ended[index] = true;
        return true;
    }
    let payload = message.payload();
    let index = u64::from_le_bytes(payload[..8].try_into().unwrap()) as usize;
    assert!(index < CHILDREN, "unknown child {index}");
    if let Some(stream) = streams[index] {
        assert_eq!(message.stream(), stream, "child {index} changed stream");
    } else {
        assert!(!streams.contains(&Some(message.stream())), "stream reused");
        streams[index] = Some(message.stream());
    }
    assert!(!ended[index], "child {index} sent data after end-of-stream");
    assert_eq!(message.seq(), seen[index].len() as u64, "child {index}");
    assert_eq!(payload, pattern(index, message.seq()), "child {index}");
    seen[index].push(message.seq());
    true
}

#[test]
fn sequencer_and_players_end_to_end() {
    if let Ok(spec) = std::env::var(CHILD_ENV) {
        return run_child(&spec);
    }
    let reader = Reader::create(Config {
        ring_size: 64 * 1024,
        max_record: 256,
        dir: "/dev/shm".into(),
    })
    .unwrap();
    let ring_path = reader.name().to_owned();
    let (control_tx, control_rx) = mpsc::channel();
    let (retire_tx, retire_rx) = mpsc::channel();
    for index in 0..CHILDREN {
        control_tx
            .send(Control::Open {
                slot: index as u32,
                uid: (index + 1) as u32,
            })
            .unwrap();
    }
    let mut fifo = Fifo::new(reader, 16, control_rx, retire_tx);
    let exe = std::env::current_exe().unwrap();
    let mut children: Vec<_> = (0..CHILDREN)
        .map(|index| {
            let stream = pack(index as u32, (index + 1) as u32);
            Some(
                Command::new(&exe)
                    .args(["sequencer_and_players_end_to_end", "--exact", "--nocapture"])
                    .env(
                        CHILD_ENV,
                        format!(
                            "{ring_path} {index} {stream} {}",
                            if index == 3 { u64::MAX } else { COUNT }
                        ),
                    )
                    .stdout(Stdio::null())
                    .spawn()
                    .unwrap(),
            )
        })
        .collect();
    let mut seen = vec![Vec::new(); CHILDREN];
    let mut streams = [None; CHILDREN];
    let mut ended = [false; CHILDREN];
    let mut killed = false;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !(seen[..3].iter().all(|items| items.len() == COUNT as usize)
        && ended[..3].iter().all(|end| *end)
        && killed)
    {
        assert!(
            Instant::now() < deadline,
            "players stalled: {:?}",
            seen.iter().map(Vec::len).collect::<Vec<_>>()
        );
        if !take(&mut fifo, &mut seen, &mut streams, &mut ended) {
            spin_loop();
        }
        if !killed && seen[3].len() >= 100 {
            let mut child = children[3].take().unwrap();
            child.kill().unwrap();
            let status = child.wait().unwrap();
            assert_eq!(status.signal(), Some(libc::SIGKILL), "child 3: {status}");
            killed = true;
        }
    }
    for (index, child) in children.iter_mut().enumerate().take(3) {
        let status = child.take().unwrap().wait().unwrap();
        assert!(status.success(), "child {index}: {status}");
    }
    let drain_deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < drain_deadline
        && take(&mut fifo, &mut seen, &mut streams, &mut ended)
    {}
    for (index, items) in seen[..3].iter().enumerate() {
        assert!(items.iter().copied().eq(0..COUNT), "child {index}");
    }
    assert!(seen[3].len() >= 100);
    assert!(seen[3].iter().copied().eq(0..seen[3].len() as u64));
    drop(fifo);
    let mut kicked = Vec::new();
    let mut finishes = 0usize;
    while let Ok(retire) = retire_rx.recv() {
        match retire {
            Retire::Kicked { slot, uid } => kicked.push(pack(slot, uid)),
            Retire::Finished { .. } => finishes += 1,
        }
    }
    for stream in kicked {
        assert!(
            !streams[..3].contains(&Some(stream)),
            "friendly player was kicked: {stream}"
        );
    }
    assert_eq!(finishes, 3);
}
