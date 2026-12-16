// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod tests {
    use exn::Result;
    use goose_format::IoError;
    use goose_format::paged::pack_u64_lanes;
    use goose_format::test_utils::decode_dict_codes;
    use goose_format::test_utils::decode_dict_codes_selected;
    use goose_format::test_utils::unpack_u64_selected;
    use goose_vector::AlignedBuffer;

    fn page(codes: &[u64], bw: u8) -> Vec<u8> {
        let mut body = vec![bw];
        pack_u64_lanes(codes, bw, &mut body);
        body
    }

    #[test]
    fn dict_codes_unpack_every_width_into_indices() {
        let mut tmp = Vec::new();
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        for bw in (0..=17u8).chain([24, 31, 32]) {
            let dict_len = if bw == 32 { usize::MAX } else { 1usize << bw };
            for rows in [0usize, 1, 7, 64, 1_001] {
                let codes: Vec<u64> = (0..rows)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        if bw == 0 {
                            0
                        } else {
                            state & ((1u64 << bw) - 1)
                        }
                    })
                    .collect();
                let body = page(&codes, bw);
                let full = decode_dict_codes(&body, rows, dict_len, &mut tmp).unwrap();
                let expected: Vec<u32> = codes.iter().map(|&c| c as u32).collect();
                assert_eq!(full.as_slice(), expected.as_slice(), "bw {bw} rows {rows}");

                // Selected rows, including positions past the page, match the lane unpacker.
                let active: Vec<u32> = (0..rows as u32 + 3).step_by(3).collect();
                let selected =
                    decode_dict_codes_selected(&body, rows, dict_len, &active, &mut tmp).unwrap();
                unpack_u64_selected(&body[1..], &active, bw, &mut tmp);
                let expected: Vec<u32> = tmp.iter().map(|&c| c as u32).collect();
                assert_eq!(
                    selected.as_slice(),
                    expected.as_slice(),
                    "bw {bw} rows {rows}"
                );
            }
        }
    }

    #[test]
    fn dict_codes_reject_corrupt_pages() {
        let mut tmp = Vec::new();
        let corrupt = |r: Result<AlignedBuffer<u32>, IoError>| {
            assert_eq!(r.err().unwrap().code, goose_ir::ErrorCode::DataCorruption);
        };
        // Codes 0..=4 against a 4-entry dictionary, at a byte-aligned and an unaligned width.
        for bw in [3u8, 8, 16] {
            let body = page(&[0, 1, 2, 3, 4], bw);
            corrupt(decode_dict_codes(&body, 5, 4, &mut tmp));
            corrupt(decode_dict_codes_selected(&body, 5, 4, &[4], &mut tmp));
            assert!(decode_dict_codes_selected(&body, 5, 4, &[0, 3], &mut tmp).is_ok());
            assert!(decode_dict_codes(&body, 5, 5, &mut tmp).is_ok());
            // Truncated packed codes.
            corrupt(decode_dict_codes(&body[..body.len() - 1], 5, 5, &mut tmp));
        }
        corrupt(decode_dict_codes(&[], 0, 1, &mut tmp));
        corrupt(decode_dict_codes(&[33], 0, 1, &mut tmp));
        corrupt(decode_dict_codes(&[0], 3, 0, &mut tmp));
        assert_eq!(
            decode_dict_codes(&[0], 3, 1, &mut tmp).unwrap().as_slice(),
            &[0, 0, 0]
        );
        // A 65,536-entry dictionary takes 16-bit codes.
        let body = page(&[0, 65_535, 300], 16);
        assert_eq!(
            decode_dict_codes(&body, 3, 65_536, &mut tmp)
                .unwrap()
                .as_slice(),
            &[0, 65_535, 300]
        );
    }
}
