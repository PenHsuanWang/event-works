# Security and data handling

Status: target controls; foundation binds loopback by default and has no business authentication. Do not expose it as a production endpoint.

| Threat | Target control | Package |
|---|---|---|
| Unauthorized submission/query/replay | Authenticate principal via configured enterprise-compatible adapter; authorize pipeline and resource ownership/role on every request; deny by default | PR03/06 |
| Topic injection / confused deputy | Server-approved pipeline destination, no topic in caller payload controls routing; least-privilege producer ACL, disable auto-topic creation where supported | PR03/05 |
| Oversized or malicious JSON | Bound body, depth/shape as needed, content type, reject trailing content; schema validation; no executable user expressions | PR03 |
| Secret exfiltration | Secret references/env injection, TLS certificate verification, no insecure bypass; redact config/errors/logs | PR03–07 |
| Replay and duplicate delivery | Scoped idempotency key and fingerprint, stable event ID, audited retries; no claim of exactly-once | PR04/05 |
| Data leak via queries/telemetry | Resource authorization, separate payload permission, redacted metadata by default; no payload in labels/traces | PR06 |
| Public repository / agent leakage | Synthetic fixtures; no company names/hosts/credentials/customer data; no uploads of real logs; review staged diff | all |
| Supply chain | Pin Go and dependencies; verify go.sum; review action SHA/image digest before governed rollout; dependency alerts | PR07 |

TLS termination/identity provider, token issuer/audience, authentication mechanism, retention, payload classification and encryption policy remain owner/environment decisions. No custom password system or public pprof by default. Separate app DB role from migration owner where supported. Restrict network policy to approved dependencies and ingress. Metrics and diagnostics must not leak high-cardinality IDs or sensitive data; authenticate/restrict diagnostic endpoints. Never disable certificate verification to resolve connectivity.

## Candidate implementation profile (D-04, D-10, D-12)

Use pluggable verified principal boundary, recommended OIDC/JWT Bearer: validate issuer, audience, expiration/not-before with bounded skew, configured allowed algorithms, trusted JWKS URL derived from approved issuer, bounded cache/network timeout and rotation; never trust token-supplied JKU/X5U or unverified claims. No homemade JWT cryptography; choose reviewed Go libraries and test rejection cases. Principal stable issuer+subject, roles/scopes mapped from verified claims via server config. Missing invalid token 401; valid but forbidden 403 for pipeline, 404 for invisible resource. Scope capabilities separately: submit pipeline, read own metadata, read payload, read all authorized scope, processing retry, publication retry, runtime admin. Operator access explicitly granted; no trust in caller-supplied owner/source. Audit actor/reason/target/timestamp for retries and privileged data access as policy requires. Browser UI no bearer token in URL or logs, same-origin preferred, CSRF protection if cookie auth introduced later; CORS deny unless explicit origin allowlist. Token/secret never persisted in job/event. Ensure no dynamic `$ref` URL loading, no arbitrary Kafka topics or external processor calls. Dependency endpoints configured by trusted deployment, TLS verify hostname/CA, rotate credentials safely. Separate migration/runtime DB grants and producer-only broker ACL; diagnostics protected on restricted interface/network. Query permission applied before pagination and payload retention checks; no unauthorized 410 disclosure. Test invalid signature/issuer/audience/expired token, key rotation/cache failure, wrong scope, cross-principal ID, topic injection, duplicate JSON key, oversized payload and log leakage. Actual provider, encryption/retention and secret rotation policy are open gates, not invented.
