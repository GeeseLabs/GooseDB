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

//! Decision-support queries with fixed validation parameters, in query-number order.

pub(super) const QUERIES: &[(&str, &str)] = &[
    ("Pricing summary", include_str!("tpch_sql/q01.sql")),
    ("Lowest-cost suppliers", include_str!("tpch_sql/q02.sql")),
    (
        "Revenue from unshipped orders",
        include_str!("tpch_sql/q03.sql"),
    ),
    (
        "Order priority and late receipt",
        include_str!("tpch_sql/q04.sql"),
    ),
    (
        "Revenue from local suppliers",
        include_str!("tpch_sql/q05.sql"),
    ),
    (
        "Discount revenue forecast",
        include_str!("tpch_sql/q06.sql"),
    ),
    ("Bilateral trade volume", include_str!("tpch_sql/q07.sql")),
    ("Market share by year", include_str!("tpch_sql/q08.sql")),
    (
        "Product profit by nation and year",
        include_str!("tpch_sql/q09.sql"),
    ),
    (
        "Customers with the highest returned revenue",
        include_str!("tpch_sql/q10.sql"),
    ),
    ("High-value inventory", include_str!("tpch_sql/q11.sql")),
    (
        "Ship modes and order priority",
        include_str!("tpch_sql/q12.sql"),
    ),
    (
        "Distribution of orders per customer",
        include_str!("tpch_sql/q13.sql"),
    ),
    (
        "Promotional revenue share",
        include_str!("tpch_sql/q14.sql"),
    ),
    (
        "Highest-revenue suppliers",
        include_str!("tpch_sql/q15.sql"),
    ),
    (
        "Suppliers per eligible part group",
        include_str!("tpch_sql/q16.sql"),
    ),
    (
        "Revenue from small-quantity orders",
        include_str!("tpch_sql/q17.sql"),
    ),
    (
        "High-volume customer orders",
        include_str!("tpch_sql/q18.sql"),
    ),
    (
        "Revenue by brand and package ranges",
        include_str!("tpch_sql/q19.sql"),
    ),
    (
        "Suppliers with promotional inventory",
        include_str!("tpch_sql/q20.sql"),
    ),
    (
        "Suppliers responsible for late orders",
        include_str!("tpch_sql/q21.sql"),
    ),
    (
        "Potential customers by calling code",
        include_str!("tpch_sql/q22.sql"),
    ),
];
