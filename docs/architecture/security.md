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
