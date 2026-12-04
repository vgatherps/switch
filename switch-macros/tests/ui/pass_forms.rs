use std::cell::Cell;
use std::future::Future;
use std::marker::PhantomData;
use std::rc::Rc;

/// Documented, public, async, with a `'static` reference argument.
#[switch_runtime::task]
pub async fn countdown(spawner: switch_runtime::Spawner, left: u32, label: &'static str) {
    if left > 0 {
        spawner.spawn(countdown(spawner.clone(), left - 1, label)).unwrap();
    }
}

/// A `!Send` future returned by a plain function.
#[switch_runtime::task]
fn local(count: Rc<Cell<u32>>) -> impl Future<Output = ()> {
    async move { count.set(count.get() + 1) }
}

struct Holder<T>(PhantomData<T>);

/// In a generic impl whose parameter the task does not use. The future type
/// still differs per `Holder<T>`, so each instantiation has its own pool.
impl<T> Holder<T> {
    #[switch_runtime::task]
    async fn bump(count: Rc<Cell<u32>>) {
        count.set(count.get() + 1);
    }
}

/// Wildcard and tuple argument patterns.
#[switch_runtime::task]
async fn destructured(_: u8, (mut left, (_, right)): (u32, (u8, u32)), out: Rc<Cell<u32>>) {
    left += right;
    out.set(out.get() + left);
}

/// Rust 2024 precise capture (`+ use<...>`).
#[switch_runtime::task]
fn precise_capture<T: 'static>(out: Rc<Cell<u32>>, value: u32) -> impl Future<Output = ()> + use<T> {
    let _ = PhantomData::<T>;
    async move { out.set(out.get() + value) }
}

fn main() {
    let mut runtime = switch_runtime::Runtime::new(0);
    let spawner = runtime.spawner();
    spawner.spawn(countdown(spawner.clone(), 3, "x")).unwrap();
    let count = Rc::new(Cell::new(0));
    spawner.spawn(local(count.clone())).unwrap();
    spawner.spawn(Holder::<u8>::bump(count.clone())).unwrap();
    spawner.spawn(Holder::<String>::bump(count.clone())).unwrap();
    spawner.spawn(destructured(9, (4, (1, 6)), count.clone())).unwrap();
    spawner.spawn(precise_capture::<u16>(count.clone(), 5)).unwrap();
    while runtime.poll(0).unwrap().live_tasks != 0 {}
    assert_eq!(count.get(), 18);
}
