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

use crate::SqlError;
use crate::syntax::catalog::CatalogCommand;
pub use crate::syntax::catalog::ContextOptions;
pub use crate::syntax::catalog::ContextStatement;
pub use crate::syntax::catalog::ContextTarget;
pub use crate::syntax::catalog::OptimizeKind;
use crate::syntax::ddl::OptionValue;

fn catalog_name(id: crate::syntax::ast::Ident) -> exn::Result<String, SqlError> {
    if id.value.is_empty() {
        exn::bail!(SqlError::invalid_sql("Session identifiers cannot be empty").with_span(id.span));
    }
    Ok(super::declared_name(&id))
}

pub(crate) fn bind_catalog_command(
    command: CatalogCommand,
) -> exn::Result<ContextStatement, SqlError> {
    Ok(match command {
        CatalogCommand::ShowDatabases => ContextStatement::ShowDatabases,
        CatalogCommand::ShowSchemas { database } => ContextStatement::ShowSchemas {
            database: database.map(catalog_name).transpose()?,
        },
        CatalogCommand::ShowTablesFrom {
            database,
            namespace,
        } => ContextStatement::ShowTablesFrom {
            database: catalog_name(database)?,
            namespace: namespace.map(catalog_name).transpose()?,
        },
        CatalogCommand::RegisterTable { name, location } => ContextStatement::RegisterTable {
            name: name
                .into_iter()
                .map(catalog_name)
                .collect::<exn::Result<_, _>>()?,
            location,
        },
        CatalogCommand::Optimize {
            kind,
            target,
            options,
        } => {
            let mut map = ContextOptions::new();
            for option in options {
                let key = option.key_text().to_ascii_lowercase();
                let value = match option.value {
                    OptionValue::Flag => "true".to_owned(),
                    OptionValue::Scalar(value) => value.into_text(),
                    OptionValue::List(values) => values
                        .into_iter()
                        .map(|v| v.into_text())
                        .collect::<Vec<_>>()
                        .join(","),
                };
                if map.insert(key, value).is_some() {
                    exn::bail!(
                        SqlError::invalid_sql("Duplicate session option").with_span(option.span)
                    );
                }
            }
            ContextStatement::Optimize {
                kind,
                target: match target {
                    Some(ContextTarget::Location(s)) => Some(ContextTarget::Location(s)),
                    Some(ContextTarget::Name(names)) => Some(ContextTarget::Name(
                        names
                            .into_iter()
                            .map(catalog_name)
                            .collect::<exn::Result<_, _>>()?,
                    )),
                    None => None,
                },
                options: map,
            }
        }
    })
}

/// Compatibility API for callers that only inspect catalog statements.
pub fn parse_context_sql(sql: &str) -> exn::Result<Option<ContextStatement>, SqlError> {
    crate::syntax::parser::catalog_command(sql)?
        .map(bind_catalog_command)
        .transpose()
        .map_err(|e| super::locate_error(sql, e))
}
