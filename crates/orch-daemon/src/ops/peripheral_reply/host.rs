//! Inactive protocol 3 replies for the model catalogue and disk templates.
//! The authenticated authority, model runtime and project config reader must
//! belong to the served project. Host paths retain the protocol 2 template
//! selector semantics. They are not paths in the SQLite data directory.
//! Definition reads take the existing template lock, which can create its
//! lock file. Nothing here registers a route or opens a project store itself.

use super::encode;
use crate::coordinator::OpResult;
use crate::ops::authorization::Authority;
use crate::ops::peripheral::{
    edit_base, list_templates, load_template, model_catalog, show_template,
    template_agent_definition,
};
use crate::ops::protocol3::permit;
use crate::ops::read_reply::ReadReply;
use orch_domain::OrchestratorConfig;
use orch_infra::models::DiscoveryRuntime;
use orch_infra::storage::org_templates::Target;
use orch_proto::ops::Request;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};
use std::sync::Arc;

/// Authorize before selecting a host path, probing an adapter or reading
/// configuration. The ordinal is supplied by the caller and does not version
/// the host files. The encoded result is bounded; the legacy producers still
/// need their own admission and allocation review before serving this reply.
#[cfg_attr(not(test), expect(dead_code, reason = "inactive until T24 routing"))]
pub(in crate::ops) async fn reply<F>(
    authority: &Authority<'_>,
    request: &RequestFrame3,
    observed_commit_seq: u64,
    runtime: Arc<dyn DiscoveryRuntime>,
    read_config: impl FnOnce() -> F,
) -> OpResult<ReadReply>
where
    F: Future<Output = OpResult<OrchestratorConfig>>,
{
    permit(authority, request)?;
    let op = request.req.name();
    let body = match &request.req {
        Request::ModelsCatalog(args) => encode(&model_catalog(runtime, args).await, op)?,
        Request::OrgTemplateList(args) => encode(&list_templates(args).await?, op)?,
        Request::OrgTemplateShow(args) => encode(&show_template(args, read_config).await?, op)?,
        Request::OrgTemplateDefinitionGet(args) => {
            encode(&edit_base(&args.selector, &Target::Org).await?, op)?
        }
        Request::OrgTemplateAgentList(args) => {
            encode(&load_template(&args.selector).await?.bundle.agents, op)?
        }
        Request::OrgTemplateAgentDefinitionGet(args) => {
            encode(&template_agent_definition(args).await?, op)?
        }
        _ => {
            return Err(crate::ops::invalid(
                "this operation does not read models or disk templates",
            ));
        }
    };
    ReadReply::new(
        OkFrame3::applied(request.id, body, observed_commit_seq),
        || op.into(),
    )
}

#[cfg(test)]
mod tests;
