//! Joined reads of the public project settings. The caller and snapshot have
//! already been checked by the joined read entry.

use orch_core::store::ReadSnapshot;
use orch_proto::error::ErrorBody;
use orch_proto::ops::Request;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};

use crate::ops::authored::definition_document;
use crate::ops::get_reply::{config, encode, entity_reply, project_prompt_mode};
use crate::ops::protocol3::refuse;
use crate::ops::read_reply::ReadReply;

pub(super) async fn reply(
    snapshot: &dyn ReadSnapshot,
    request: &RequestFrame3,
    commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    let (body, label) = match &request.req {
        Request::ConfigGet(args) => {
            let body = encode(&config::value(snapshot, &args.key).await?)?;
            return entity_reply(request.id, body, commit_seq, "config", &args.key);
        }
        Request::ConfigDefinitionGet(_) => {
            let view = definition_document(&config::canonical(snapshot).await?)?;
            (encode(&view)?, "project config definition")
        }
        Request::ConfigPromptModeGet(_) => {
            let mode = project_prompt_mode(snapshot).await?;
            (encode(&mode)?, "project prompt mode")
        }
        _ => return Err(refuse("this operation does not read project settings")),
    };
    ReadReply::new(OkFrame3::applied(request.id, body, commit_seq), || {
        label.into()
    })
}
