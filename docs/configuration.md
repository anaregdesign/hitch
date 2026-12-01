# Hitch configuration

Pass startup configuration through environment variables. The Store command
rejects command-line arguments. The Go configuration applies the defaults below.

## Store

| Variable | Required or default | Format and purpose |
| --- | --- | --- |
| `HITCH_STORE_ID` | Required | Nonzero decimal Store ID. It must match the certificate's Store identity and the opened data directory. |
| `HITCH_STORE_DATA_DIR` | Required | Path to this Store's persistent directory. Each Store requires its own directory. |
| `HITCH_STORE_SEEDS` | Required | Three comma-separated `id=https://host:port` bootstrap Store origins. Use the same list on every Store. |
| `HITCH_STORE_LISTEN_ADDR` | `:8443` | TCP listen address in `host:port` form. |
| `HITCH_STORE_BOOTSTRAP` | `false` | Set to `true` for an initial three-voter member in the fixed-range milestone. Keep the same bootstrap configuration when restarting that Store. |
| `HITCH_CLUSTER_INCARNATION` | Required for bootstrap | Nonzero 16-byte cluster incarnation encoded as 32 hexadecimal digits. Use the same value across the initial voters. |
| `HITCH_STORE_SPLITS` | `0000000180` at bootstrap | Comma-separated hexadecimal physical key boundaries in increasing order. A boundary begins with the four-byte Keyspace ID. |
| `HITCH_TLS_CERT_FILE` | Required | Path to the leaf-first PEM certificate chain. |
| `HITCH_TLS_KEY_FILE` | Required | Path to the PEM private key for the certificate. |
| `HITCH_TLS_CA_FILE` | Required | Path to the PEM trust anchors. |

Provision a Store certificate for both server and client TLS authentication.
Give it a DNS or IP SAN matching its advertised origin and one Hitch URI SAN of
the form `hitch://store/1`, with its own Store ID. Gateway and operator
identities use `hitch://gateway/<name>` and `hitch://operator/<name>`.
