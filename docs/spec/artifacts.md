# Native artifact uploads

`artifactreceiver` accepts one uncompressed ELF debug file or Mach-O DWARF
member at `POST /artifacts/v1/native`. It relays the file to the
[FuseScope backend intake](https://github.com/fuseone-io/fusescope/blob/main/docs/api/native-artifact-intake.md).
The backend verifies the file's identity, applies the organization's quota and
stores the binary and index. This follows [collector ADR 0006](../adr/0006-single-ingress.md)
and [FuseScope ADR 0011](https://github.com/fuseone-io/fusescope/blob/main/docs/adr/0011-native-symbolication.md).

## Request

Send the binary as `application/octet-stream`, up to 16 MiB. Use a secret
ingestion key with the `artifacts` signal in `Authorization: Bearer <key>`,
`signoz-ingestion-key` or `SigNoz-Api-Key`. The receiver checks the key
against the OpAMP ingest policy, derives the organization from it and rejects
a conflicting `FuseScope-Artifact-Organization`. The backend rechecks the key
before reading the file. The collector sends its own short-lived intake
credential as the backend authorization. It receives that credential over
authenticated OpAMP and holds it only in memory. Both HTTP connections use
TLS 1.3, and the collector verifies the backend certificate and hostname.

| Header | Value |
| --- | --- |
| `FuseScope-Artifact-Kind` | `debuginfo` for ELF or `dsym` for Mach-O DWARF |
| `FuseScope-Artifact-Identity` | Lowercase ELF build ID or Mach-O UUID in hexadecimal |
| `FuseScope-Artifact-Architecture` | Architecture such as `arm64` or `x86_64` |
| `FuseScope-Artifact-Application` | Optional RUM application UUID within the key's organization |
| `FuseScope-Artifact-Release` and `FuseScope-Artifact-Service` | Optional provenance |

A successful upload returns HTTP 201 with a JSON receipt containing `id` and
`digest`. HTTP 503 with `Retry-After` indicates missing policy or collector
credentials, a busy receiver or an unavailable backend. Statuses for other
rejections follow the backend contract.

## Collector configuration

Enable the receiver on the ingress collector that already has the authenticated
`fusescope_opamp` extension. Add `artifactreceiver` to the existing logs
pipeline's receiver list so the collector starts its HTTP listener. That
pipeline receives no records from artifact uploads.

```yaml
receivers:
  artifactreceiver:
    endpoint: 0.0.0.0:8445
    tls:
      cert_file: /etc/fusescope/tls/tls.crt
      key_file: /etc/fusescope/tls/tls.key
    backend_url: https://fusescope-opamp.internal:4321
    backend_tls:
      ca_file: /etc/fusescope/tls/backend-ca.crt
```

Set `backend_url` to the origin of the backend's private TLS OpAMP listener.
For a named OpAMP extension, set `ingest_policy` to its component ID.
`max_body_size` can lower the upload limit in bytes. The listener accepts up
to 128 concurrent connections and relays one upload at a time.
