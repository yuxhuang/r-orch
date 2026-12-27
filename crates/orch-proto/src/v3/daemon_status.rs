//! `daemon.status` on protocol 3, **inactive** (contracts 2D and 4A).
//!
//! It names every member of the protocol 2 result. Two differ: what only
//! storage can tell is marked unreadable rather than failing the reply, and the
//! storage health member is added.

use super::storage_health::{StorageHealth, disclosed};
use crate::ops::results::{DispatchState, OwnershipStatus};
use crate::path::WirePath;
use serde::{Deserialize, Serialize};

/// The dispatch member: the switch, or the word `unreadable`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Dispatch3 {
    Read(DispatchState),
    Unread(Unreadable),
}

/// The one word a part the daemon could not read is given as.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Unreadable {
    #[serde(rename = "unreadable")]
    Unreadable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonStatus3 {
    pub pid: u32,
    pub project_root: WirePath,
    pub socket: WirePath,
    pub protocol: u32,
    pub binary: String,
    pub instance: String,
    pub executable: WirePath,
    pub started_at: String,
    pub dispatch: Dispatch3,
    /// `null`: storage could not be read. It is not an empty list.
    #[serde(deserialize_with = "Option::deserialize")]
    pub running_tasks: Option<Vec<String>>,
    pub sessions: u32,
    pub session_cap: u32,
    pub busy_rejections: u64,
    pub ownership: OwnershipStatus,
    pub removed_env: Vec<String>,
    /// Told to the owner's CLI session alone. Absent never means healthy.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "disclosed"
    )]
    pub health: Option<StorageHealth>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn status() -> Value {
        let path = json!({"utf8": "/invented"});
        json!({
            "pid": 1, "project_root": path, "socket": path, "protocol": 3,
            "binary": "invented", "instance": "invented", "executable": path,
            "started_at": "2026-01-01T00:00:00.000Z",
            "dispatch": "unreadable", "running_tasks": null,
            "sessions": 1, "session_cap": 2, "busy_rejections": 0,
            "ownership": "held", "removed_env": []
        })
    }

    #[test]
    fn an_unread_base_is_marked_and_the_member_is_left_out() {
        let decoded: DaemonStatus3 = serde_json::from_value(status()).expect("decode");
        assert_eq!(decoded.dispatch, Dispatch3::Unread(Unreadable::Unreadable));
        assert_eq!((&decoded.running_tasks, &decoded.health), (&None, &None));
        assert_eq!(serde_json::to_value(&decoded).expect("encode"), status());

        let mut read = status();
        read["dispatch"] = json!({"dispatch_on": true, "batch_active": false});
        read["running_tasks"] = json!(["tsk_1"]);
        let decoded: DaemonStatus3 = serde_json::from_value(read.clone()).expect("decode");
        assert_eq!(serde_json::to_value(&decoded).expect("encode"), read);
    }

    #[test]
    fn the_member_is_never_null_and_the_count_is_never_absent() {
        let mut null = status();
        null["health"] = Value::Null;
        assert!(serde_json::from_value::<DaemonStatus3>(null).is_err());

        let mut absent = status();
        absent
            .as_object_mut()
            .expect("an object")
            .remove("running_tasks");
        assert!(serde_json::from_value::<DaemonStatus3>(absent).is_err());

        let mut word = status();
        word["dispatch"] = json!("off");
        assert!(serde_json::from_value::<DaemonStatus3>(word).is_err());
    }
}
