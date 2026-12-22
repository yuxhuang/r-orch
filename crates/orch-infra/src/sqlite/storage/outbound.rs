//! Fixed-size canonical commitments; diagnostic text is never retry authority.
use super::*;
use orch_core::store::{UnitOfWork, outbound::OutboundIdentityMatch as Match};
use orch_domain::{Message, MessageStatus};
use rusqlite::OptionalExtension;
use sha2::{Digest, Sha256};

pub(super) fn owner(caller: &Caller) -> store::Result<()> {
    if matches!(caller.principal, store::Principal::Owner { .. }) {
        Ok(())
    } else {
        Err(StoreError::Unrepresentable)
    }
}

// Streaming framing uses the same SHA-256 identity assumption as blob hashes.
// No JSON allocation or additional copy/publication of large text is needed.
fn commitment(project: &str, message: &Message) -> [u8; 32] {
    fn text(hash: &mut Sha256, value: &str) {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value.as_bytes());
    }
    fn optional(hash: &mut Sha256, value: Option<&str>) {
        hash.update([u8::from(value.is_some())]);
        if let Some(value) = value {
            text(hash, value);
        }
    }
    let mut hash = Sha256::new();
    hash.update(b"orch:outbound-message-identity:v1\0");
    text(&mut hash, project);
    text(&mut hash, &message.id);
    text(&mut hash, message.channel.as_str());
    text(&mut hash, &message.from_agent_id);
    optional(&mut hash, message.to_agent_id.as_deref());
    text(&mut hash, &message.subject);
    text(&mut hash, &message.body);
    optional(&mut hash, message.team_id.as_deref());
    optional(&mut hash, message.reply_to.as_deref());
    hash.finalize().into()
}

fn read(
    tx: &rusqlite::Transaction<'_>,
    caller: &Caller,
    message: &Message,
    row: Option<Record>,
) -> Result<Match> {
    let (form, id) = super::super::retry_message::message::key(&message.id);
    let stored: Option<(i64, Vec<u8>)> = tx
        .query_row(
            "SELECT version,commitment FROM outbound_message_identity
             WHERE project_id=?1 AND id_form=?2 AND id=?3",
            rusqlite::params![caller.project, form, id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match (row, stored) {
        (None, None) => Ok(Match::Missing),
        (Some(_), None) => Ok(Match::LegacyAmbiguous),
        (Some(_), Some((1, digest))) if digest.len() == 32 => {
            Ok(if digest == commitment(&caller.project, message) {
                Match::Match
            } else {
                Match::Conflict
            })
        }
        _ => Err(SqliteError::MessageCorrupt {
            form,
            check: "outbound identity association",
            locator: "",
        }),
    }
}

impl ReadView<'_, '_> {
    pub(super) fn outbound_identity(&self, message: &Message) -> Result<Match> {
        owner(self.caller)?;
        self.observed(read(
            self.tx,
            self.caller,
            message,
            self.get(EntityKind::Message, &message.id)?,
        ))
    }
}

impl Unit<'_, '_> {
    pub(super) fn read_outbound_identity(&self, message: &Message) -> store::Result<Match> {
        owner(self.caller)?;
        port(self.ensure_committable())?;
        let row = self.get(EntityKind::Message, &message.id)?;
        self.observed(read(self.tx, self.caller, message, row))
    }

    pub(super) fn create_outbound(&mut self, message: Message) -> store::Result<Record> {
        owner(self.caller)?;
        port(self.ensure_committable())?;
        match self.read_outbound_identity(&message)? {
            Match::Match => {
                return self
                    .get(EntityKind::Message, &message.id)?
                    .ok_or(StoreError::Unrepresentable);
            }
            Match::Conflict | Match::LegacyAmbiguous => return Err(StoreError::Unrepresentable),
            Match::Missing => {}
        }
        if message.status != MessageStatus::Pending || message.delivered_at.is_some() {
            return Err(StoreError::Unrepresentable);
        }
        // The outer savepoint also contains position/revision and blob registrations.
        // Catching an identity insert failure must not retain a message without it.
        let (form, id) = super::super::retry_message::message::key(&message.id);
        let digest = commitment(&self.caller.project, &message);
        let result = self
            .tx
            .execute_batch("SAVEPOINT orch_outbound")
            .map_err(Into::into);
        self.observed(result)?;
        let result: Result<Record> = (|| {
            let row = self.create(Entity::Message(Box::new(message)))?;
            self.tx.execute(
                "INSERT INTO outbound_message_identity(project_id,id_form,id,version,commitment)
                 VALUES(?1,?2,?3,1,?4)",
                rusqlite::params![self.caller.project, form, id, digest.as_slice()],
            )?;
            self.tx.execute_batch("RELEASE orch_outbound")?;
            Ok(row)
        })();
        let result = match result {
            Ok(row) => Ok(row),
            Err(error) => {
                if let Err(cleanup) = self
                    .tx
                    .execute_batch("ROLLBACK TO orch_outbound; RELEASE orch_outbound")
                {
                    super::super::writer::contain::cleanup_failed(error, cleanup);
                }
                Err(error)
            }
        };
        self.observed(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn outbound_identity_framing_matches_independent_python_vector() {
        let message: Message = serde_json::from_value(serde_json::json!({
            "id": "id\u{0}🦀", "channel": "direct", "from_agent_id": "s",
            "to_agent_id": "a@w", "subject": "ab", "body": "c",
            "created_at": "irrelevant", "status": "pending", "reply_to": ""
        }))
        .unwrap();
        let digest = commitment("p", &message);
        assert_eq!(
            digest
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            "01423810f6af57d8da697769344591feaf8b413b3fb4761f7038f509ae698819"
        );
        let mut changed = message.clone();
        changed.subject = "a".into();
        changed.body = "bc".into();
        assert_ne!(digest, commitment("p", &changed));
        changed = message.clone();
        changed.reply_to = None;
        assert_ne!(digest, commitment("p", &changed));
        assert_ne!(digest, commitment("q", &message));
    }
}
