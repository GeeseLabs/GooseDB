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

mod uncertainty_tests {
    use goose_ir::stats::cardinality::*;
    use goose_ir::stats::test_utils::input_product;
    use goose_ir::stats::*;

    #[test]
    fn uniform_domain_prior_is_the_mean_of_the_conditional_match_rates() {
        let rows = CardinalityEstimate {
            base_rows: 1024.,
            est_rows: 128.,
        };
        for n in [1u32, 2, 25, 33, 1024] {
            let expected = (1..=n).map(|d| 128. * 128. / f64::from(d)).sum::<f64>() / f64::from(n);
            let evidence =
                uncertain_join(rows, rows, f64::from(n), [None; 2], [Some(1024.); 2]).unwrap();
            assert!((evidence.risk - expected).abs() < expected * 2e-8);
            assert_eq!(evidence.capped_floor.costing_value(), 16.);
            assert_eq!(evidence.upper.unwrap().costing_value(), 1024 * 1024);
        }
    }

    #[test]
    fn filtered_key_cost_preserves_the_certified_input_product() {
        let fact = CardinalityEstimate {
            base_rows: 10_000.,
            est_rows: 10_000.,
        };
        let dim = CardinalityEstimate {
            base_rows: 1_000.,
            est_rows: 60.,
        };
        let known = Some(Estimate::Point {
            value: 200,
            source: Provenance::Catalog,
        });
        let cap = Some(Estimate::Upper {
            limit: 1_000,
            source: Provenance::ParquetFooter,
        });
        for (a, b, evidence) in [(fact, dim, [known, cap]), (dim, fact, [cap, known])] {
            let priced = uncertain_join(
                a,
                b,
                1_000.,
                evidence,
                [Some(a.base_rows), Some(b.base_rows)],
            )
            .unwrap();
            assert_eq!(priced.assumed_domain, 200.);
            assert_eq!(priced.risk, 3_000.);
            assert_eq!(priced.upper.unwrap().upper_bound(), Some(10_000_000));
        }
        let unknown = uncertain_join(fact, dim, 1_000., [known, None], [None; 2]).unwrap();
        assert_eq!(unknown.assumed_domain, 1_000.);
    }

    #[test]
    fn missing_domains_and_certificates_are_independent() {
        let rows = CardinalityEstimate {
            base_rows: 100.,
            est_rows: 50.,
        };
        let bound = |limit| {
            Some(Estimate::Upper {
                limit,
                source: Provenance::LiteralDomain,
            })
        };
        let unknown = uncertain_join(rows, rows, 100., [None; 2], [None; 2]).unwrap();
        let one_cap = uncertain_join(rows, rows, 100., [bound(3), None], [None; 2]).unwrap();
        assert_eq!(one_cap.risk, unknown.risk);
        assert!(one_cap.upper.is_none());
        let both = uncertain_join(
            rows,
            rows,
            100.,
            [bound(3), bound(5)],
            [Some((1u64 << 62) as f64); 2],
        )
        .unwrap();
        assert_eq!(both.capped_floor.costing_value(), 500.);
        assert!(both.risk > one_cap.risk);
        assert_eq!(both.upper.unwrap().costing_value(), 1u128 << 124);
        let loose = uncertain_join(rows, rows, 100., [bound(256); 2], [None; 2]).unwrap();
        assert_eq!(loose.capped_floor, unknown.capped_floor);
        assert_eq!(input_product([Some(2f64.powi(64)); 2]), None);
        let point = Estimate::Point {
            value: 7,
            source: Provenance::Catalog,
        };
        let partial = uncertain_join(rows, rows, 25., [Some(point), None], [None; 2]).unwrap();
        let expected = (1..=25).map(|d| 2500. / f64::from(d.max(7))).sum::<f64>() / 25.;
        assert!((partial.risk - expected).abs() < 1e-8);
        assert!(uncertain_join(rows, rows, 100., [Some(point); 2], [None; 2]).is_none());
        let empty = uncertain_join(rows, rows, 100., [None; 2], [Some(0.), Some(100.)]).unwrap();
        assert_eq!((empty.risk, empty.capped_floor.costing_value()), (0., 0.));
    }
}
