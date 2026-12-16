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

use std::collections::BTreeMap;
use std::fmt;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use super::ddl::SqlOption;

pub type ContextOptions = BTreeMap<String, String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OptimizeKind {
    Auto,
    Table,
    Database,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContextTarget<Name = String> {
    Name(Vec<Name>),
    Location(String),
}

#[derive(Clone)]
pub enum CatalogStatement<Options, Name = String> {
    ShowDatabases,
    ShowSchemas {
        database: Option<Name>,
    },
    ShowTablesFrom {
        database: Name,
        namespace: Option<Name>,
    },
    RegisterTable {
        name: Vec<Name>,
        location: String,
    },
    Optimize {
        kind: OptimizeKind,
        target: Option<ContextTarget<Name>>,
        options: Options,
    },
}

pub type ContextStatement = CatalogStatement<ContextOptions>;
pub type CatalogCommand = CatalogStatement<Vec<SqlOption>, super::ast::Ident>;

impl ContextStatement {
    pub fn allowed_read_only(&self) -> bool {
        matches!(
            self,
            Self::ShowDatabases | Self::ShowSchemas { .. } | Self::ShowTablesFrom { .. }
        )
    }

    pub fn result_schema(&self) -> Schema {
        let text = |name| Field::new(name, DataType::Utf8, false);
        let flag = |name| Field::new(name, DataType::Boolean, false);
        let size = |name| Field::new(name, DataType::Int64, false);
        Schema::new(match self {
            Self::ShowDatabases => vec![
                text("name"),
                text("kind"),
                text("source"),
                flag("read_only"),
                flag("is_default"),
            ],
            Self::ShowSchemas { .. } => vec![text("schema_name"), text("catalog_name")],
            Self::ShowTablesFrom { .. } => vec![text("table_name"), text("namespace")],
            Self::RegisterTable { .. } => vec![text("table_name"), text("table_uuid")],
            Self::Optimize { .. } => vec![
                text("target"),
                text("kind"),
                size("files_before"),
                size("files_after"),
                size("bytes_before"),
                size("bytes_after"),
                flag("dry_run"),
            ],
        })
    }
}

impl<T, N> fmt::Debug for CatalogStatement<T, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ContextStatement([redacted])")
    }
}
