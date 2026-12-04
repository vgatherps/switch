/// XORs a frame payload piece, carrying its position across pieces.
pub(crate) fn apply(bytes: &mut [u8], mask: Option<[u8; 4]>, phase: &mut usize) {
    let Some(key) = mask else { return };
    let start = *phase & 3;
    let word = u64::from_ne_bytes(core::array::from_fn(|i| key[(start + i) & 3]));
    let (chunks, tail) = bytes.as_chunks_mut::<8>();
    for chunk in chunks {
        *chunk = (u64::from_ne_bytes(*chunk) ^ word).to_ne_bytes();
    }
    for (i, byte) in tail.iter_mut().enumerate() {
        *byte ^= key[(start + i) & 3];
    }
    *phase += bytes.len();
}

/// Copies `src` into `dst` while XORing with the 4-byte WebSocket mask `key` (phase 0)
/// in a single pass. `dst` and `src` must have the same length.
pub(crate) fn copy_masked(dst: &mut [u8], src: &[u8], key: [u8; 4]) {
    assert_eq!(dst.len(), src.len());
    let word = u64::from_ne_bytes([
        key[0], key[1], key[2], key[3], key[0], key[1], key[2], key[3],
    ]);
    let (dst_chunks, dst_tail) = dst.as_chunks_mut::<8>();
    let (src_chunks, src_tail) = src.as_chunks::<8>();
    for (d, s) in dst_chunks.iter_mut().zip(src_chunks.iter()) {
        *d = (u64::from_ne_bytes(*s) ^ word).to_ne_bytes();
    }
    for (i, (d, &s)) in dst_tail.iter_mut().zip(src_tail.iter()).enumerate() {
        *d = s ^ key[i & 3];
    }
}

#[cfg(test)]
mod tests {
    use super::{apply, copy_masked};

    #[test]
    fn copy_masked_matches_scalar_small_cases() {
        let key = [0x19, 0xa4, 0x63, 0xfe];
        for len in [0, 1, 3, 4, 7, 8, 9, 15, 16, 17, 31, 32, 33] {
            let src: Vec<u8> = (0..len)
                .map(|i| (i as u8).wrapping_mul(37).wrapping_add(11))
                .collect();
            let expected: Vec<u8> = src.iter().enumerate().map(|(i, b)| b ^ key[i & 3]).collect();
            let mut dst = vec![0xaa; len];
            copy_masked(&mut dst, &src, key);
            assert_eq!(dst, expected, "len={len}");
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn copy_masked_matches_scalar_for_lengths_and_offsets() {
        let key = [0x19, 0xa4, 0x63, 0xfe];
        for len in 0..=129 {
            for src_off in 0..8 {
                for dst_off in 0..8 {
                    let src_buf: Vec<u8> = (0..src_off + len + 8)
                        .map(|i| (i as u8).wrapping_mul(53).wrapping_add(7))
                        .collect();
                    let src = &src_buf[src_off..src_off + len];
                    let mut dst_buf = vec![0xcc; dst_off + len + 8];
                    let expected: Vec<u8> =
                        src.iter().enumerate().map(|(i, b)| b ^ key[i & 3]).collect();
                    copy_masked(&mut dst_buf[dst_off..dst_off + len], src, key);
                    assert_eq!(
                        &dst_buf[dst_off..dst_off + len],
                        expected.as_slice(),
                        "len={len} src_off={src_off} dst_off={dst_off}"
                    );
                    assert!(dst_buf[..dst_off].iter().all(|&b| b == 0xcc));
                    assert!(dst_buf[dst_off + len..].iter().all(|&b| b == 0xcc));
                }
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore)]
    fn matches_scalar_for_phases_lengths_offsets_and_pieces() {
        let key = [0x19, 0xa4, 0x63, 0xfe];
        for phase in 0..4 {
            for len in 0..=129 {
                for offset in 0..8 {
                    for mask in [None, Some(key)] {
                        let original: Vec<u8> = (0..offset + len + 8)
                            .map(|i| (i as u8).wrapping_mul(37).wrapping_add(11))
                            .collect();
                        let mut expected = original.clone();
                        let mut expected_phase = phase;
                        if let Some(key) = mask {
                            for byte in &mut expected[offset..offset + len] {
                                *byte ^= key[expected_phase % 4];
                                expected_phase += 1;
                            }
                        }
                        let mut actual = original.clone();
                        let mut actual_phase = phase;
                        apply(&mut actual[offset..offset + len], mask, &mut actual_phase);
                        assert_eq!(actual, expected, "phase={phase} len={len} offset={offset} mask={mask:?}");
                        assert_eq!(actual_phase, expected_phase);

                        let mut actual = original;
                        let mut actual_phase = phase;
                        let split = len / 3;
                        apply(&mut actual[offset..offset + split], mask, &mut actual_phase);
                        apply(&mut actual[offset + split..offset + len], mask, &mut actual_phase);
                        assert_eq!(actual, expected, "split phase={phase} len={len} offset={offset} mask={mask:?}");
                        assert_eq!(actual_phase, expected_phase);
                    }
                }
            }
        }
    }
}
