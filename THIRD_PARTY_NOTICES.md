# booeluo distribution notices

The [MIT license](LICENSE) covers this project's original work. Each dependency retains its own terms.

## Go commands and API

Processing images and the bundled Moebooru image include `/usr/share/licenses/booeluo/`.
The directory contains the project license, this index and the following build outputs.

| Component | Terms | Location in the directory |
| --- | --- | --- |
| Go runtime and standard library | BSD-style and bundled notices | `go/LICENSE`, `go/version.txt` and applicable vendor files |
| pgx, pgpassfile, pgservicefile and puddle | MIT | `go/github.com/jackc/` |
| nats.go, nkeys and nuid | Apache-2.0 | `go/github.com/nats-io/` |
| go-yaml v3 | MIT and Apache-2.0 | `go/go.yaml.in/yaml/` |
| klauspost/compress and golang.org/x modules | BSD-style and component-specific notices | `go/github.com/klauspost/` and `go/golang.org/x/` |
| Swagger UI 5.36.0 | Apache-2.0 and bundled dependencies | API image only, `swagger-ui/` with [upstream notices](internal/modules/api/swagger/UPSTREAM.md) |
| Moebooru | [ISC-style license](https://github.com/moebooru/moebooru/blob/fc5b4e2810d799075cfc28b350d6a819ea8f3100/LICENSE) | Moebooru image only, `Moebooru-LICENSE` and the original `/app/LICENSE` |

The [collector](scripts/collect-licenses.sh) uses each command's dependency graph. Only modules used by that command appear in `go/modules.txt`. Their license files live under versioned module paths. Review the index after changing [go.mod](go.mod).

When distributing a binary separately, run the collector with the same revision, target platform and build settings. For example, run this from the repository root for the Linux API and include the output directory with the executable.

```sh
CGO_ENABLED=0 GOOS=linux sh scripts/collect-licenses.sh ./cmd/api ./dist/api-licenses
```

## Embedded web UI

Run `make web-build` after installing the locked dependencies. Keep `web/dist/LICENSE.txt` and `web/dist/THIRD_PARTY_LICENSES.txt` with the browser assets.
Vite reports the bundled packages, including React, React DOM, TanStack Query and React Router. Check the report for missing license text before distribution.

## Deployment components

Caddy (Apache-2.0), PostgreSQL, pgvector, NATS Server and ClamAV run as separate services. Caddy is consumed as the unmodified digest-pinned upstream image; no custom module is built. ClamAV uses GPL-2.0. Preserve the notices and satisfy the applicable source distribution requirements if you redistribute those images.
The Go module list does not cover operating system packages, CA certificates, Ruby gems or upstream Moebooru assets. Retain upstream materials and review the actual images when distributing them.
