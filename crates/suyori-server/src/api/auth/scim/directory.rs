//! Validate principal deltas and reconstruct missing changes from authenticated
//! SCIM list pages. Never infer membership from the caller's User payload.

use std::collections::BTreeSet;

use serde::Deserialize;
use suyori_contracts::suyori::plugin::v1::{HandleScimResponse, IdentityPrincipal};
use uuid::Uuid;

use super::{Directory, Method, Unavailable};
use crate::store::{UserRecord, scim_pg::Account};

const PAGE_SIZE: usize = 200;
const MAX_USERS: usize = 100_000;
const MAX_DIRECTORY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    schemas: Vec<String>,
    total_results: usize,
    start_index: usize,
    items_per_page: usize,
    #[serde(rename = "Resources")]
    resources: Vec<Resource>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Resource {
    id: String,
    external_id: Option<String>,
    user_name: String,
    display_name: String,
    active: bool,
    groups: Vec<Group>,
    emails: Vec<Email>,
}

#[derive(Deserialize)]
struct Group {
    display: String,
}

#[derive(Deserialize)]
struct Email {
    value: String,
}

impl Resource {
    fn principal(self) -> IdentityPrincipal {
        IdentityPrincipal {
            external_subject: self.external_id.unwrap_or_else(|| self.id.clone()),
            username: self.user_name,
            display_name: self.display_name,
            email: self
                .emails
                .into_iter()
                .next()
                .map(|e| e.value)
                .unwrap_or_default(),
            groups: self.groups.into_iter().map(|g| g.display).collect(),
            active: self.active,
            claims: [("scim_id".to_owned(), self.id)].into_iter().collect(),
            ..Default::default()
        }
    }
}

#[derive(Default)]
struct Seen {
    subjects: BTreeSet<String>,
    ids: BTreeSet<String>,
}

impl Seen {
    fn check(&mut self, principal: &IdentityPrincipal) -> Result<String, Unavailable> {
        let id = principal.claims.get("scim_id").ok_or(Unavailable)?;
        if id.trim().is_empty()
            || principal.username.trim().is_empty()
            || principal.external_subject.trim().is_empty()
            || !self.subjects.insert(principal.external_subject.clone())
            || !self.ids.insert(id.clone())
        {
            return Err(Unavailable);
        }
        Ok(id.to_owned())
    }
}

impl Page {
    fn validate(&self, received: usize, total: Option<usize>) -> Result<(), Unavailable> {
        if !self
            .schemas
            .iter()
            .any(|s| s == "urn:ietf:params:scim:api:messages:2.0:ListResponse")
            || self.total_results > MAX_USERS
            || total.is_some_and(|n| n != self.total_results)
            || self.start_index != received + 1
            || received > self.total_results
            || self.items_per_page != self.resources.len()
            || self.items_per_page != (self.total_results - received).min(PAGE_SIZE)
        {
            return Err(Unavailable);
        }
        Ok(())
    }
}

impl Directory {
    fn account(
        &self,
        principal: &IdentityPrincipal,
        seen: &mut Seen,
    ) -> Result<Account, Unavailable> {
        let resource_id = seen.check(principal)?;
        let roles = if principal.active {
            self.state.resolve_roles_from_groups(&principal.groups)
        } else {
            BTreeSet::new()
        };
        let user = UserRecord {
            user_id: Uuid::now_v7(),
            identity_plugin_id: self.provider.clone(),
            external_subject: principal.external_subject.clone(),
            username: principal.username.clone(),
            display_name: if principal.display_name.trim().is_empty() {
                principal.username.clone()
            } else {
                principal.display_name.clone()
            },
            email: principal.email.clone(),
            active: principal.active,
            roles,
        };
        Ok(Account { resource_id, user })
    }

    pub(super) async fn snapshot(&self) -> Result<Vec<Account>, Unavailable> {
        let mut total = None;
        let mut accounts = Vec::new();
        let mut seen = Seen::default();
        let mut budget = MAX_DIRECTORY_BYTES;
        loop {
            let query = format!("startIndex={}&count={PAGE_SIZE}", accounts.len() + 1);
            let response = self
                .dispatch(&Method::GET, "/scim/v2/Users", &query, &[])
                .await?;
            if response.status_code != 200 {
                return Err(Unavailable);
            }
            budget = budget.checked_sub(response.body.len()).ok_or(Unavailable)?;
            let page: Page = serde_json::from_slice(&response.body).map_err(|_| Unavailable)?;
            page.validate(accounts.len(), total)?;
            total = Some(page.total_results);
            for resource in page.resources {
                accounts.push(self.account(&resource.principal(), &mut seen)?);
            }
            if accounts.len() == page.total_results {
                return Ok(accounts);
            }
        }
    }

    pub(super) fn changes(
        &self,
        response: &HandleScimResponse,
        method: &Method,
        path: &str,
    ) -> Result<(Vec<Account>, Vec<String>), Unavailable> {
        let upserts = &response.upserted_principals;
        let inactive = &response.deactivated_subjects;
        if (400..500).contains(&response.status_code) && upserts.is_empty() && inactive.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        if !(200..300).contains(&response.status_code) {
            return Err(Unavailable);
        }
        let mut seen = Seen::default();
        let accounts = upserts
            .iter()
            .map(|p| self.account(p, &mut seen))
            .collect::<Result<Vec<_>, _>>()?;
        let mut deleted = Vec::new();
        if path == "/scim/v2/Users" || path.starts_with("/scim/v2/Users/") {
            if method == Method::DELETE {
                let [subject] = inactive.as_slice() else {
                    return Err(Unavailable);
                };
                if subject.trim().is_empty() || !accounts.is_empty() {
                    return Err(Unavailable);
                }
                deleted.push(subject.to_owned());
            } else {
                let [account] = accounts.as_slice() else {
                    return Err(Unavailable);
                };
                if !inactive.is_empty()
                    && (account.user.active
                        || inactive.as_slice() != [account.user.external_subject.as_str()])
                {
                    return Err(Unavailable);
                }
            }
        } else if !inactive.is_empty() {
            return Err(Unavailable);
        }
        Ok((accounts, deleted))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resource(id: &str, subject: &str) -> Resource {
        Resource {
            id: id.to_owned(),
            external_id: Some(subject.to_owned()),
            user_name: "viewer".to_owned(),
            display_name: "Viewer".to_owned(),
            active: true,
            groups: vec![],
            emails: vec![],
        }
    }

    #[test]
    fn reject_partial_unstable_and_repeated_pages() {
        let mut page = Page {
            schemas: vec!["urn:ietf:params:scim:api:messages:2.0:ListResponse".into()],
            total_results: 201,
            start_index: 201,
            items_per_page: 1,
            resources: vec![resource("a", "user-a")],
        };
        assert!(page.validate(200, Some(201)).is_ok());
        assert!(page.validate(200, Some(202)).is_err());
        assert!(page.validate(0, None).is_err());
        page.start_index = 1;
        assert!(page.validate(0, None).is_err());
        page.total_results = 1;
        page.items_per_page = 0;
        assert!(page.validate(0, None).is_err());
        page.resources.clear();
        assert!(page.validate(0, None).is_err());
    }

    #[test]
    fn repeated_id_or_subject_cannot_alias_an_account() {
        let mut seen = Seen::default();
        assert!(seen.check(&resource("a", "user-a").principal()).is_ok());
        assert!(seen.check(&resource("a", "user-b").principal()).is_err());
        assert!(seen.check(&resource("b", "user-a").principal()).is_err());
    }
}
