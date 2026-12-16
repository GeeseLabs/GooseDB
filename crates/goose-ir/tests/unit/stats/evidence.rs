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
    use goose_ir::stats::*;

    #[test]
    fn costing_preserves_certificates_beyond_the_exact_float_range() {
        let n = (1_u64 << 53) + 1;
        let estimate = Estimate::Upper {
            limit: n,
            source: Provenance::IcebergSummary,
        }
        .as_rows();
        assert!(matches!(estimate, Estimate::Upper { .. }));
        assert_eq!(estimate.upper_bound().unwrap() as u64, n + 1);
        let estimate = Estimate::Exact {
            value: n,
            source: Provenance::Catalog,
        }
        .as_rows();
        assert_eq!(estimate.costing_value() as u64, n - 1);
        assert_eq!(estimate.upper_bound().unwrap() as u64, n + 1);
        let lo = (1_u64 << 53) + 3;
        let sketch = Estimate::Sketch {
            point: lo,
            interval: Some((lo, lo + 2)),
            source: Provenance::Catalog,
        }
        .as_rows();
        assert!(
            matches!(sketch, Estimate::Sketch { interval: Some((lower, upper)), .. }
            if lower as u64 == lo - 1 && upper as u64 == lo + 3)
        );
    }
    #[test]
    fn confidence_intervals_do_not_prove_cardinality_bounds() {
        let sketch = Estimate::Sketch {
            point: 8,
            interval: Some((6, 10)),
            source: Provenance::IcebergTheta { snapshot: 17 },
        };
        assert_eq!(sketch.upper_bound(), None);
        let filtered = sketch.restricted_to(20, Provenance::LiteralDomain);
        assert_eq!(filtered.costing_value(), 8);
        assert_eq!(filtered.upper_bound(), Some(20));
        assert_eq!(
            filtered.to_string(),
            "derived:point=8(iceberg-theta,snapshot=17):hi=20(literal-domain)"
        );
        assert_eq!(filtered.restricted_to(100, Provenance::Catalog), filtered);
        let smaller = filtered.restricted_to(3, Provenance::LiteralDomain);
        assert_eq!(smaller.costing_value(), 3);
        assert_eq!(smaller.upper_bound(), Some(3));
    }
}
