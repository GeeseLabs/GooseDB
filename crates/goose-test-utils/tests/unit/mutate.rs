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
    use std::panic::catch_unwind;

    use goose_test_utils::fuzz::smoke;
    use goose_test_utils::test_utils::MAX_INPUT_BYTES;

    #[test]
    fn mutations_are_deterministic_and_bounded() {
        let corpus = vec![b"SELECT 1".to_vec(), vec![0; 32]];
        let mut first = Vec::new();
        let mut second = Vec::new();
        smoke(7, 200, &corpus, |input| first.push(input.to_vec()));
        smoke(7, 200, &corpus, |input| second.push(input.to_vec()));
        assert_eq!(first, second);
        assert_eq!(first.len(), 202);
        assert!(first.iter().all(|input| input.len() <= MAX_INPUT_BYTES));
        assert!(first.iter().skip(2).any(|input| !corpus.contains(input)));
    }

    #[test]
    fn panics_report_the_failing_input() {
        let err = catch_unwind(|| smoke(1, 0, &[vec![0xAB]], |_| panic!("boom"))).unwrap_err();
        let message = err.downcast_ref::<String>().unwrap();
        assert!(
            message.contains("boom") && message.ends_with("input: ab"),
            "{message}"
        );
    }
}
