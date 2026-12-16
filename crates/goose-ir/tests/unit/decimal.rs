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
    use std::collections::BTreeSet;
    use std::collections::HashSet;

    use goose_ir::decimal::*;
    use goose_ir::*;
    use goose_value::decimal::checked;
    use goose_value::decimal::parse;

    #[test]
    fn equivalent_decimal_keys_and_wide_intermediates() {
        let a = parse("-1.20", 3, 2).unwrap();
        let b = parse("-1.2", 38, 1).unwrap();
        assert_eq!(a, b);
        assert_eq!(HashSet::from([a.clone(), b.clone()]).len(), 1);
        assert_eq!(BTreeSet::from([a, b]).len(), 1);
        let hi = checked(10i128.pow(38) - 1, 38, 38).unwrap();
        assert_eq!(
            arithmetic(&hi, BinaryOp::Mul, &hi).unwrap(),
            checked(10i128.pow(38) - 2, 38, 38).unwrap()
        );
        assert!(
            arithmetic(
                &checked(10i128.pow(38) - 1, 38, 0).unwrap(),
                BinaryOp::Add,
                &V_ONE
            )
            .is_err()
        );
        assert_eq!(parse("-1.255", 4, 2).unwrap().to_string(), "-1.26");
        assert!(checked(1, 39, 2).is_err());
        assert_eq!(parse("1e-5", 12, 6).unwrap().to_string(), "0.000010");
        assert_eq!(parse("1.25E2", 5, 2).unwrap().to_string(), "125.00");
        assert!(V_ONE.cast_to(&DataType::Decimal(38, 100)).is_err());
        let zero = parse("0", 3, 2).unwrap();
        for numerator in [&hi, &zero] {
            assert!(matches!(
                arithmetic(numerator, BinaryOp::Div, &zero),
                Err(IrError::DivisionByZero(_))
            ));
        }
    }
    const V_ONE: ScalarValue = ScalarValue::Int64(1);
}
