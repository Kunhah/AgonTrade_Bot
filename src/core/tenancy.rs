use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UserId(pub Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OrgId(pub Uuid);

pub trait ScopeId: Copy {
    fn as_uuid(self) -> Uuid;
    fn scope_label(self) -> &'static str;
}

impl ScopeId for UserId {
    fn as_uuid(self) -> Uuid {
        self.0
    }

    fn scope_label(self) -> &'static str {
        "user"
    }
}

impl ScopeId for OrgId {
    fn as_uuid(self) -> Uuid {
        self.0
    }

    fn scope_label(self) -> &'static str {
        "org"
    }
}

impl From<Uuid> for UserId {
    fn from(value: Uuid) -> Self {
        Self(value)
    }
}

impl From<Uuid> for OrgId {
    fn from(value: Uuid) -> Self {
        Self(value)
    }
}

#[derive(Debug, Clone)]
pub struct Tenant {
    pub id: Uuid,
    pub name: String,
    pub status: TenantStatus,
}

#[derive(Debug, Clone)]
pub enum TenantStatus {
    Active,
    Suspended,
    Pending,
}

#[derive(Debug, Clone)]
pub struct Account {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub label: String,
    pub status: AccountStatus,
}

#[derive(Debug, Clone)]
pub enum AccountStatus {
    Active,
    Disabled,
}

#[derive(Debug, Clone)]
pub enum Role {
    Admin,
    Trader,
    Viewer,
}
