use reqwest::Method;
use serde::Serialize;
use uuid::Uuid;

use crate::client::HttpClient;
use crate::errors::Error;
use crate::types::{BotDeskAssignment, Desk, DeskBotsEnvelope, NewDesk, UpdateDesk};

pub struct DesksResource<'a> {
    http: &'a HttpClient,
}

impl<'a> DesksResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    pub async fn create(&self, org_id: Uuid, body: NewDesk) -> Result<Desk, Error> {
        self.http
            .request_with_body(Method::POST, &format!("/api/orgs/{org_id}/desks"), &body)
            .await
    }

    pub async fn list(
        &self,
        org_id: Uuid,
        include_inactive: bool,
    ) -> Result<Vec<Desk>, Error> {
        let query: Vec<(&str, String)> = if include_inactive {
            vec![("include_inactive", "true".to_string())]
        } else {
            vec![]
        };
        self.http
            .request_with_query(Method::GET, &format!("/api/orgs/{org_id}/desks"), &query)
            .await
    }

    pub async fn get(&self, org_id: Uuid, desk_id: Uuid) -> Result<Desk, Error> {
        self.http
            .request(
                Method::GET,
                &format!("/api/orgs/{org_id}/desks/{desk_id}"),
            )
            .await
    }

    pub async fn update(
        &self,
        org_id: Uuid,
        desk_id: Uuid,
        patch: UpdateDesk,
    ) -> Result<Desk, Error> {
        let body = DeskPatchJson::from_patch(patch);
        self.http
            .request_with_body(
                Method::PATCH,
                &format!("/api/orgs/{org_id}/desks/{desk_id}"),
                &body,
            )
            .await
    }

    pub async fn delete(&self, org_id: Uuid, desk_id: Uuid) -> Result<(), Error> {
        self.http
            .request_empty(
                Method::DELETE,
                &format!("/api/orgs/{org_id}/desks/{desk_id}"),
            )
            .await
    }

    pub async fn assign_bot(
        &self,
        org_id: Uuid,
        desk_id: Uuid,
        bot_id: Uuid,
    ) -> Result<BotDeskAssignment, Error> {
        #[derive(Serialize)]
        struct AssignBody {
            bot_id: Uuid,
        }
        self.http
            .request_with_body(
                Method::POST,
                &format!("/api/orgs/{org_id}/desks/{desk_id}/bots"),
                &AssignBody { bot_id },
            )
            .await
    }

    pub async fn unassign_bot(
        &self,
        org_id: Uuid,
        desk_id: Uuid,
        bot_id: Uuid,
    ) -> Result<(), Error> {
        self.http
            .request_empty(
                Method::DELETE,
                &format!("/api/orgs/{org_id}/desks/{desk_id}/bots/{bot_id}"),
            )
            .await
    }

    pub async fn list_bots(
        &self,
        org_id: Uuid,
        desk_id: Uuid,
    ) -> Result<Vec<BotDeskAssignment>, Error> {
        let envelope: DeskBotsEnvelope = self
            .http
            .request(
                Method::GET,
                &format!("/api/orgs/{org_id}/desks/{desk_id}/bots"),
            )
            .await?;
        Ok(envelope.bots)
    }
}

/// Wire serialization for `UpdateDesk`. We hand-roll this so JSON
/// `null` cleanly distinguishes "clear the description" from "leave
/// it alone".
#[derive(Serialize, Default)]
struct DeskPatchJson {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    /// `None` = leave alone (omitted); `Some(None)` = clear (null);
    /// `Some(Some(s))` = set.
    #[serde(skip_serializing_if = "Option::is_none", with = "serde_with_option_option")]
    description: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_active: Option<bool>,
}

impl DeskPatchJson {
    fn from_patch(patch: UpdateDesk) -> Self {
        Self {
            name: patch.name,
            description: patch.description,
            is_active: patch.is_active,
        }
    }
}

// Tiny serde helper to serialize `Option<Option<T>>` as either
// "field absent" (outer None), "field: null" (Some(None)), or
// "field: value" (Some(Some(v))).
mod serde_with_option_option {
    use serde::ser::Serializer;
    use serde::Serialize;

    pub fn serialize<T, S>(value: &Option<Option<T>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        T: Serialize,
        S: Serializer,
    {
        match value {
            // Outer `None` means "leave alone" — `skip_serializing_if`
            // upstream stops us before we ever reach here.
            None => serializer.serialize_none(),
            // Explicit `null`: clear the field on the server.
            Some(None) => serializer.serialize_none(),
            // Concrete value: set the field.
            Some(Some(v)) => v.serialize(serializer),
        }
    }
}
