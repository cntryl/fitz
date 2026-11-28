# Auth and Browser Deployment

This guide describes Fitz authentication and the browser-facing controls
implemented by the broker. The repository Compose files bind published ports to
loopback and use development credentials; they are examples for local use.

## Authenticated Deployment Baseline

Use this baseline whenever `FITZ_AUTH_REQUIRED=true` or when the admin surface
is exposed beyond loopback:

- Runtime JWT verification uses `FITZ_JWT_JWKS_MAP`.
- Admin uses `FITZ_ADMIN_AUTH_MODE=protected`.
- Browser traffic arrives through external TLS termination.
- `FITZ_WS_ALLOWED_ORIGINS` and `FITZ_ADMIN_PUBLIC_ORIGIN` are exact public
  origins, not wildcard or loopback placeholders.

## Runtime Auth

Set at least these environment values:

```sh
FITZ_AUTH_REQUIRED=true
FITZ_JWT_JWKS_MAP=https://idp.example=https://idp.example/.well-known/jwks.json
FITZ_JWT_AUDIENCES=fitz
FITZ_ROUTE_FAMILIES=1
FITZ_ROUTE_FAMILY_MAP=acme=1
```

Add claim-source overrides only when your identity provider requires them, for
example `FITZ_AUTH_ORG_CLAIM` or `FITZ_ROUTE_FAMILY_CLAIM`.

Configuration constraints:

- Use HTTPS JWKS URLs only.
- Keep `FITZ_JWT_ALLOW_INSECURE_HTTP=false`.
- Do not use `FITZ_JWT_HMAC_SECRET` outside testing or local prototyping.
- Issue short-lived tokens and reconnect with a fresh token on expiry.

When Fitz rejects a runtime JWT, the CONNECT failure log includes bounded
diagnostics for the algorithm, key ID, issuer, audience, time bounds, configured
permission-source names, and values found in those permission sources. The log
uses a short SHA-256 token fingerprint for correlation. It never includes the
compact JWT or signature. The added diagnostic fields exclude the subject,
identity values, and unrelated claims. Treat the reported header and payload
fields as untrusted troubleshooting input; they are decoded only after the
normal verification path has rejected the token.

## Admin and Browser Perimeter

Set at least these environment values:

```sh
FITZ_ADMIN_AUTH_MODE=protected
FITZ_ROOT_PASSWORD=<secret>
FITZ_ADMIN_PUBLIC_ORIGIN=https://admin.example.com
FITZ_ADMIN_COOKIE_SECURE=true
FITZ_WS_ALLOWED_ORIGINS=https://app.example.com
FITZ_ASSUME_EXTERNAL_TLS=true
```

Operational expectations:

- Put Fitz behind a TLS-terminating load balancer, reverse proxy, sidecar, or
  other trusted network boundary.
- Fitz rejects startup when runtime auth or protected admin is configured on a
  non-loopback bind without `FITZ_ASSUME_EXTERNAL_TLS=true`. This is an explicit
  deployment assertion; Fitz does not terminate TLS itself.
- Keep the backend listener reachable only from that trusted edge.
- Keep raw TCP disabled unless you explicitly need it, or protect it with a
  trusted TLS/private-network path.
- Protected admin session cookies expire across broker restarts because the
  signing key is process-ephemeral.
- Admin login bodies are small and bounded, password verification runs off the
  transport executor, and repeated failures from one client address are
  rate-limited. Keep an edge rate limit as an additional distributed control.
- JWKS downloads use HTTPS, strict time and size limits, a shared cache, and
  coalesced refreshes. A missing key ID does not trigger an unrestricted
  identity-provider request for every connection.

## ECS Fargate with an Application Load Balancer

Use a Fargate task in a private subnet with no public IP. Point the ALB's
HTTPS listener at an HTTP target group with IP targets on the Fitz HTTP port.
Use `/readyz` as the target group's HTTP health check. Fitz serves the UI,
HTTP API, and the WebSocket upgrade on this target port.

```dotenv
FITZ_BIND_ADDR=0.0.0.0
FITZ_HTTP_PORT=4090
FITZ_TCP_ENABLED=false
FITZ_ASSUME_EXTERNAL_TLS=true
FITZ_AUTH_REQUIRED=true
FITZ_ADMIN_AUTH_MODE=protected
FITZ_ADMIN_PUBLIC_ORIGIN=https://fitz.example.com
FITZ_ADMIN_COOKIE_SECURE=true
FITZ_WS_ALLOWED_ORIGINS=https://fitz.example.com
```

Add the runtime trust settings that match your clients and provision protected
admin credentials separately. For cloud task identities, see
[workload identity](../user-guides/workload-identity.md). Use
[admin OIDC](../user-guides/admin-oidc.md) for browser login or mount the root
password through the task's secret configuration.

Allow inbound TCP 4090 on the Fitz task security group only from the ALB
security group. Allow the application tasks to reach the TLS entry point.
Broker clients connect to `wss://fitz.example.com/ws` and verify the certificate
and hostname. When private workers cannot use the public ALB, use an internal
TLS entry point and give it the same restricted target access. The edge can
forward HTTP inside the VPC. Direct client access to the plaintext target
would bypass the TLS boundary even with `FITZ_ASSUME_EXTERNAL_TLS=true`.

Prove the perimeter from a client task before enabling workload credentials.

1. Verify the ALB target is healthy and the browser sees HTTPS and secure
   admin cookies.
2. Verify an authorized WebSocket client can CONNECT and a client with an
   invalid token cannot.
3. Confirm the client task cannot connect to the Fitz task's direct TCP 4090
   or 4091. The ALB should still reach TCP 4090.
4. Confirm the Fitz task can reach the public provider signing-key endpoints
   over HTTPS. Keep this egress separate from the ALB-to-task hop.

## Azure Container Apps

Use HTTP ingress with `targetPort: 4090` and `allowInsecure: false`. Set
`external` according to who needs the endpoint. Clients use
`wss://<ingress-host>/ws`, including callers inside the environment. The
ingress handles TLS and forwards HTTP to Fitz. Keep `FITZ_TCP_ENABLED=false`
and set `FITZ_ASSUME_EXTERNAL_TLS=true`. Set the admin origin and WebSocket
origin allowlist to the exact HTTPS origins used by callers. Configure an
HTTP readiness probe on `/readyz`.

If callers use managed identity, request an app-only Entra access token for
the broker resource and supply it to the SDK token callback. Configure the
resource app to emit `idtyp=app`, and bind the matching tenant, audience,
principal object ID and client ID in Fitz. [ACA ingress configuration](https://learn.microsoft.com/en-us/azure/container-apps/ingress-how-to) ·
[Entra workload trust](../user-guides/workload-identity.md#azure)

## Kubernetes

This layout applies to AKS, EKS, GKE and on-premises clusters.

1. Give Fitz a `ClusterIP` Service on port `4090`. Point an HTTPS Gateway or
   a WebSocket-capable Ingress controller at the Service and forward HTTP to
   the pods. In GKE, an HTTPS Gateway can use an Application Load Balancer.
2. Apply the same Fitz settings as in the Fargate section. Replace the
   origins with the public hostnames used by the Gateway. Configure an HTTP
   readiness probe on `/readyz`.
3. Use a CNI that enforces `NetworkPolicy`. Allow ingress to Fitz's HTTP
   target port from the gateway data plane only. Keep raw TCP disabled for
   this layout. Clients use the TLS endpoint, including clients in the
   cluster.
4. Give each deployment its own storage namespace and use the documented
   [writer lease and replacement model](cloud-setup.md#container-deployment-and-explicit-sharding).
   A pod becoming reachable does not mean the broker is ready to serve.

| Cluster | Token supplied to Fitz |
| --- | --- |
| AKS | An Entra app-only access token from AKS Workload ID. Exchange the pod's projected token for an access token for the broker resource. |
| EKS | An AWS STS outbound identity token. EKS Pod Identity or IRSA supplies role credentials to the AWS SDK. Use those to call regional STS for the broker audience. |
| GKE | A Google-signed ID token from a Google service account for the broker audience. Configure the pod identity to obtain an ID token as that account, and bind its numeric ID. |
| On-premises | A projected pod-bound ServiceAccount token with an explicit Kubernetes trust-file binding. Existing JWT issuers remain an option. |

[AKS Workload ID](https://learn.microsoft.com/en-us/azure/aks/workload-identity-overview) ·
[EKS Pod Identity and IRSA](https://docs.aws.amazon.com/eks/latest/userguide/pod-id-how-it-works.html) ·
[GKE Workload Identity Federation](https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity) ·
[Kubernetes Services](https://kubernetes.io/docs/concepts/services-networking/service/) ·
[Native Kubernetes workload trust](../user-guides/workload-identity.md#kubernetes-serviceaccount-tokens)

## Google Cloud Run

A Cloud Run service can carry the Fitz HTTP and WebSocket transport. Set the
container port to Fitz's HTTP port and use the HTTPS transport settings
above. Cloud Run applies its request timeout to WebSockets, so clients need
to reconnect with a fresh token. Treat this as a transport option. Validate
the storage, process lifetime and single-writer behavior of the service
before using it for a durable broker. Use GKE when deploying Fitz alongside
a private Cassie pgwire endpoint. [Cloud Run WebSockets](https://cloud.google.com/run/docs/triggering/websockets)

## Telemetry

Keep telemetry on the private network. Run an OpenTelemetry Collector
alongside Fitz or at a restricted internal endpoint. Export traces over
OTLP gRPC, scrape Prometheus metrics separately, and collect container
logs through the platform pipeline. See [OpenTelemetry configuration](observability.md#opentelemetry)
for server settings and a receiver example.

## Deployment verification

For each target, verify the edge is healthy, a browser receives secure admin
cookies, an allowed client can CONNECT and use its permitted routes, and a
wrong audience or identity is rejected. Check that direct access to the
plaintext target is denied from application workloads. Test reconnect with a
fresh token and verify broker readiness after replacement. Record the image
and platform configuration. Local protocol and startup tests do not qualify a
live cloud or Kubernetes deployment.

## What Not To Reuse From Local Examples

Do not carry these local-development conveniences into an externally reachable
deployment:

- `FITZ_ADMIN_AUTH_MODE=open`
- `FITZ_JWT_HMAC_SECRET`
- `FITZ_JWT_ALLOW_INSECURE_HTTP=true`
- `FITZ_ASSUME_LOCAL_LOOPBACK_EDGE=true`
- loopback-only or placeholder origins
- repository Compose files without reviewing their loopback bindings,
  credentials, and storage settings
