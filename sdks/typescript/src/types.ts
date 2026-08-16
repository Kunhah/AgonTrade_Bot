// Response shapes returned by the EpochalQuant API. These mirror the
// Rust `Serialize` types on the server — keep them in sync when the
// API surface changes.

export type Uuid = string;
export type IsoDateTime = string;

// -- Webhooks ----------------------------------------------------------------

export interface Webhook {
  webhook_id: Uuid;
  org_id: Uuid;
  name: string;
  url: string;
  event_types: string[];
  is_active: boolean;
  max_attempts: number;
  created_at: IsoDateTime;
  updated_at: IsoDateTime;
  last_success_at: IsoDateTime | null;
  last_failure_at: IsoDateTime | null;
  consecutive_failures: number;
}

export interface CreateWebhookRequest {
  name: string;
  url: string;
  event_types?: string[];
  max_attempts?: number;
}

export interface CreateWebhookResponse extends Webhook {
  /** The signing secret, surfaced exactly once at creation. */
  signing_secret: string;
}

export interface UpdateWebhookRequest {
  name?: string;
  url?: string;
  event_types?: string[];
  is_active?: boolean;
  max_attempts?: number;
}

export interface WebhookDelivery {
  delivery_id: Uuid;
  webhook_id: Uuid;
  org_id: Uuid;
  event_id: Uuid;
  event_type: string;
  payload: unknown;
  status: "queued" | "in_flight" | "succeeded" | "failed" | "dead";
  attempt_count: number;
  next_attempt_at: IsoDateTime;
  last_http_status: number | null;
  last_response_body: string | null;
  last_error: string | null;
  duration_ms: number | null;
  created_at: IsoDateTime;
  updated_at: IsoDateTime;
  completed_at: IsoDateTime | null;
}

// -- Desks -------------------------------------------------------------------

export interface Desk {
  desk_id: Uuid;
  org_id: Uuid;
  name: string;
  description: string | null;
  is_active: boolean;
  created_by: Uuid | null;
  created_at: IsoDateTime;
  updated_at: IsoDateTime;
}

export interface NewDesk {
  name: string;
  description?: string;
}

export interface UpdateDesk {
  name?: string;
  description?: string | null;
  is_active?: boolean;
}

export interface BotDeskAssignment {
  bot_id: Uuid;
  desk_id: Uuid;
  org_id: Uuid;
  assigned_by: Uuid | null;
  assigned_at: IsoDateTime;
}

// -- Limits ------------------------------------------------------------------

export type ExchangeCapSource = "tier" | "org_override";

export interface ExchangeCapStatus {
  scope: "user" | "org";
  cap: number;
  in_use: number;
  source: ExchangeCapSource;
  active_brokers: string[];
}

export interface UserCapStatus {
  org_id: Uuid;
  cap: number | null;
  in_use: number;
}

export interface RetentionStatus {
  org_id: Uuid;
  retention_days: number | null;
  tables: {
    table: string;
    oldest_at: IsoDateTime | null;
    row_count: number;
  }[];
}

// -- Branding ----------------------------------------------------------------

export interface Branding {
  org_id: Uuid;
  brand_name: string | null;
  accent_color: string | null;
  secondary_color: string | null;
  logo_url: string | null;
  favicon_url: string | null;
  theme_mode: string | null;
}

export interface BrandingPatch {
  brand_name?: string | null;
  accent_color?: string | null;
  secondary_color?: string | null;
  logo_url?: string | null;
  favicon_url?: string | null;
  theme_mode?: string | null;
}

// -- SAML --------------------------------------------------------------------

export interface SamlIdpConfig {
  org_id: Uuid;
  is_enabled: boolean;
  idp_entity_id: string;
  idp_sso_url: string;
  idp_slo_url: string | null;
  idp_x509_certificate: string;
  name_id_format: string;
  attribute_mapping: Record<string, unknown>;
  created_by: Uuid | null;
  created_at: IsoDateTime;
  updated_at: IsoDateTime;
  sp_entity_id: string;
  sp_acs_url: string;
}

export interface SamlIdpConfigInput {
  idp_entity_id: string;
  idp_sso_url: string;
  idp_slo_url?: string;
  idp_x509_certificate: string;
  name_id_format?: string;
  attribute_mapping?: Record<string, unknown>;
  is_enabled?: boolean;
}

// -- SLA ---------------------------------------------------------------------

export interface SlaReport {
  target: number;
  current_status: "up" | "degraded" | "down";
  last_heartbeat_at: IsoDateTime | null;
  windows: {
    label: string;
    window_minutes: number;
    up_minutes: number;
    uptime_ratio: number;
    meets_target: boolean;
  }[];
}

// -- API Keys ----------------------------------------------------------------

export interface ApiKeyView {
  key_id: Uuid;
  org_id: Uuid;
  user_id: Uuid;
  prefix: string;
  label: string | null;
  scopes: string[];
  created_at: IsoDateTime;
  last_used_at: IsoDateTime | null;
  expires_at: IsoDateTime | null;
  revoked_at: IsoDateTime | null;
}

export interface CreateApiKeyRequest {
  label?: string;
  expires_at?: IsoDateTime;
}

export interface CreateApiKeyResponse {
  key_id: Uuid;
  prefix: string;
  label: string | null;
  created_at: IsoDateTime;
  expires_at: IsoDateTime | null;
  /** Plaintext key. Surfaced exactly once at creation. */
  api_key: string;
}
