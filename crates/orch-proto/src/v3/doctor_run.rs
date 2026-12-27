//! `doctor.run` on protocol 3, **inactive** (contract 4A): the probes of the
//! protocol 2 report, unchanged, and the storage health member.

use super::storage_health::{StorageHealth, disclosed};
use crate::ops::results::DoctorReport;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoctorReport3 {
    #[serde(flatten)]
    pub report: DoctorReport,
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

    #[test]
    fn without_the_member_the_report_is_the_protocol_2_report() {
        let probes = json!({"checks": [], "adapters_ready": 1, "adapters_total": 2});
        let decoded: DoctorReport3 = serde_json::from_value(probes.clone()).expect("decode");
        assert_eq!(decoded.health, None);
        assert_eq!(serde_json::to_value(&decoded).expect("encode"), probes);

        let mut null = probes;
        null["health"] = Value::Null;
        assert!(serde_json::from_value::<DoctorReport3>(null).is_err());
    }
}
