struct Pair {
    left: u8,
    right: u8,
}

#[switch_runtime::task]
async fn destructured(Pair { left, right }: Pair) {
    let _ = (left, right);
}

#[switch_runtime::task]
async fn by_ref(ref value: u8) {
    let _ = value;
}

fn main() {}
