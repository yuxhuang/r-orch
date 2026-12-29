//! Inactive `org.template.definition.apply`, `.agent.add` and
//! `.agent.definition.apply`. The templates stay files on disk, with the
//! selector, lock, validation and digest of the protocol-2 handlers. No database
//! row changes and no request key is kept, so a repeated request runs again.
//!
//! The template lock is shared with other projects, so it is awaited outside the
//! project gate, as protocol 2 does. Publication runs in a task that owns that
//! lock, so losing the caller does not stop it. Nothing here waits for it when
//! the daemon stops.

use orch_infra::storage::org_templates::{LockedTemplate, Mutation, Target};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::args::{DefinitionInput, TemplateSelector};
use serde::Serialize;

use orch_domain::org_templates::{Bundle, validate_id};

use super::staging::StagingChanges;
use super::{AdmittedChange, controls, documents};
use crate::ops::peripheral::{
    agent_addition, apply_candidate, open_apply, open_writable, selected_agent,
};
use crate::ops::protocol3::{Executed, refuse};

#[cfg(test)]
mod tests;

impl AdmittedChange {
    pub(in crate::ops::authorization) async fn run_template_change(
        self,
        staging: &StagingChanges,
    ) -> Result<Executed, ErrorBody> {
        controls::settle_external_with_hint(
            self.request.req.name(),
            &self.cancelled,
            self.write_template(staging),
        )
        .await
    }

    async fn write_template(&self, staging: &StagingChanges) -> Result<Executed, ErrorBody> {
        match &self.request.req {
            Request::OrgTemplateDefinitionApply(args) => {
                let bundle = self
                    .apply_template(staging, &args.selector, Target::Org, &args.definition)
                    .await?;
                applied(&bundle.org)
            }
            Request::OrgTemplateAgentDefinitionApply(args) => {
                validate_id(&args.agent).map_err(|error| refuse(&error))?;
                let name = args.agent.as_str();
                let target = Target::Agent(name.to_owned());
                let bundle = self
                    .apply_template(staging, &args.selector, target, &args.definition)
                    .await?;
                let agent = selected_agent(bundle, name).map_err(written)?;
                applied(&agent)
            }
            Request::OrgTemplateAgentAdd(args) => {
                let input =
                    documents::read(staging, self.session, &self.cancelled, &args.input).await?;
                let (agent, bytes) = agent_addition(&input).map_err(documents::not_executed)?;
                let locked = open_writable(&args.selector)
                    .await
                    .map_err(documents::not_executed)?;
                let target = Target::Agent(agent.name.clone());
                self.publish(locked, target, Mutation::Add(bytes)).await?;
                applied(&agent)
            }
            _ => Err(refuse("this operation does not write a template")),
        }
    }

    async fn apply_template(
        &self,
        staging: &StagingChanges,
        selector: &TemplateSelector,
        target: Target,
        definition: &DefinitionInput,
    ) -> Result<Bundle, ErrorBody> {
        let (locked, current) = open_apply(selector, &target, definition)
            .await
            .map_err(documents::not_executed)?;
        let input =
            documents::read(staging, self.session, &self.cancelled, &definition.input).await?;
        let candidate = apply_candidate(&current, &input, &target, definition)
            .map_err(documents::not_executed)?;
        self.publish(locked, target, Mutation::Replace(candidate))
            .await
    }

    async fn publish(
        &self,
        locked: LockedTemplate,
        target: Target,
        mutation: Mutation,
    ) -> Result<Bundle, ErrorBody> {
        documents::check_live(&self.cancelled)?;
        locked
            .publish(target, mutation)
            .await
            .map_err(documents::publication_error)
    }
}

/// A failure after the file was published.
fn written(mut error: ErrorBody) -> ErrorBody {
    error.execution = Execution::Completed;
    error
}

fn applied(result: &impl Serialize) -> Result<Executed, ErrorBody> {
    serde_json::to_string(result)
        .map(Executed::Applied)
        .map_err(|_| {
            ErrorBody::new(
                ErrorCode::General,
                "the change was made, but its result could not be encoded",
                Execution::Completed,
            )
        })
}
