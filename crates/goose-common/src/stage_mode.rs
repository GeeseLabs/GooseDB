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

use crate::IrError;

/// Execution policy for distributed stage boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StageExecutionMode {
    #[default]
    Auto,
    Interactive,
    Batch,
}

impl StageExecutionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Interactive => "interactive",
            Self::Batch => "batch",
        }
    }
}

impl std::str::FromStr for StageExecutionMode {
    type Err = IrError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "auto" => Ok(Self::Auto),
            "interactive" => Ok(Self::Interactive),
            "batch" => Ok(Self::Batch),
            _ => Err(IrError::invalid_plan(
                "stage_execution_mode must be auto, interactive or batch",
            )),
        }
    }
}
