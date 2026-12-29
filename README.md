# Streamhouse Hands-on

The Streamhouse workshop on open source only — **Apache Flink 1.20**, **Apache
Fluss 1.0** and **Apache Iceberg 1.10**, with Apache Polaris, MinIO, Trino, Apache
Kafka (with Kafbat UI), PostgreSQL and Grafana — all in one Docker Compose stack.

![](docs/streamhouse_diagram.png)

This page is how to deploy it. Once it is up:

- [WORKSHOP.md](WORKSHOP.md) — the attendee walkthrough, Lab 1 to Lab 5, plus the bonus Lab 6 (ask Claude through an MCP server).
- [docs/REFERENCE.md](docs/REFERENCE.md) — architecture, how each piece is wired and why,
  running steps from a terminal, troubleshooting.

---

## Requirements

| | Minimum | Notes |
|---|---|---|
| **Memory for Docker** | **10 GB** | About 7–8 GB in use with every lab job running. On Docker Desktop, set it under *Settings → Resources*; on Linux, Docker uses the host's memory, so the machine needs ~16 GB. |
| **CPU** | 4 cores | Tested with 12. |
| **Disk** | 20 GB free | About 11 GB of images and 270 MB of JARs on the first run, plus data. |
| **Docker** | Docker Engine with **Compose v2 ≥ 2.20** | `docker compose version` to check. |
| **Tools** | `bash`, `curl`, `jq`, `git` | `start.sh` uses `curl` and `jq`. |
| **Internet access** | On the first run | Images from Docker Hub and quay.io, JARs from Maven Central, Python packages from PyPI. |
| **Free ports** | 80, 3000, 5432, 5433, 8080–8084, 8181, 8978, 9000, 9001, 9123, 19092 | Stop any other Docker Compose stack using them first. |

Images exist for both x86_64 and arm64 (Apple Silicon, AWS Graviton); the stack has been
tested on Apple Silicon and is built for x86_64 EC2 instances.

---

## Run locally

```bash
git clone https://github.com/campossalex/streaming_lakehouse.git
cd streaming_lakehouse

./start.sh --services-only
```

Then open **http://localhost** — the environment homepage, with a link to every tool.

`start.sh` downloads the JARs on first run, starts the stack and waits until every
service is healthy, then prints the URLs and a runbook of manual commands. The two modes:

| Command | Result | Use it for |
|---|---|---|
| `./start.sh --services-only` | Everything running, nothing submitted; the tiering service deployed but not started | **A workshop** — attendees start from Lab 1 |
| `./start.sh` | Also submits every lab job and starts tiering | **A demo** — the finished state of all labs |
| add `--reset` to either | Wipes every volume first: Fluss, the lake, Kafka, PostgreSQL | **Handing a clean environment** to the next group |

To stop:

```bash
docker compose down -v      # stop everything and delete its data
```

`./start.sh --reset` is the only clean restart — see
[docs/REFERENCE.md → Teardown](docs/REFERENCE.md#teardown) for why a plain `down`/`up` is not.

---

## Run on AWS

The same stack on a single EC2 instance, with Terraform, in one command each way:

```bash
deploy/aws/deploy.sh --services-only    # a workshop: preflight, create, upload this folder, start
deploy/aws/deploy.sh                    # a demo: the same, with every lab job submitted
deploy/aws/destroy.sh                   # remove everything it created
```

The instance (`m7g.2xlarge`, 8 vCPU and 32 GB) is reachable only from the deploying
machine's public IP. You need the AWS CLI with working credentials and Terraform or Docker.
[deploy/aws/README.md](deploy/aws/README.md) has the details: what it creates, the preflight
checks, and how to pick another size.

For attendees on other machines, add the venue's egress range to the firewall:
`EXTRA_CIDRS=198.51.100.0/24 deploy/aws/deploy.sh --services-only`.

### Network

**Inbound — the security group.** Nothing in this stack has authentication: Grafana runs
as anonymous admin, the Flink Web UI accepts JAR uploads and runs them (arbitrary code),
the SQL Gateway executes any SQL, and MinIO uses default keys. **Never open these ports
to `0.0.0.0/0`.** `deploy.sh` refuses that, and lets in only your own IP plus
`EXTRA_CIDRS`. Both get every port below except 9123 and 19092, which stay closed:

| Port | Service | Who needs it |
|---|---|---|
| 22 | SSH | Your IP |
| 80 | Environment homepage | Attendees |
| 8084 | Flink SQL editor | Attendees |
| 8081 | Flink Web UI | Attendees |
| 8978 | CloudBeaver (Trino) | Attendees |
| 9001 | MinIO Console | Attendees |
| 8082 | Kafbat UI (Kafka) | Attendees |
| 3000 | Grafana | Attendees |
| 8080 | Trino Web UI | Attendees (optional) |
| 8090 | Fluss MCP server | Attendees (Lab 6, bonus) |
| 5432, 5433, 8083, 8181, 9000, 9123, 19092 | PostgreSQL (shop, dwh), SQL Gateway, Polaris REST API, S3 API, Fluss, Kafka | **Nobody** — the containers reach each other on the internal Docker network; these are only for your own clients |

**Outbound.** The instance needs internet access on the first `./start.sh` (and on every
`--reset`, for the Python packages): Docker Hub, Maven Central, PyPI, GitHub. In a private subnet that means a NAT gateway.

**How the URLs work.** The homepage and the SQL editor build every link from the address
you opened them with, so `http://<public-ip>` or `http://<public-dns>` just works — no
configuration. Share **`http://<public-ip-or-dns>`** with attendees.

**Kafka from outside the instance does not work as-is.** Kafka advertises its external
listener as `localhost:19092`, so a Kafka client on another machine connects and is then
redirected to its own localhost. This does not affect the labs (every client runs inside
the Docker network). To produce from outside, change `EXTERNAL://localhost:19092` in
`KAFKA_ADVERTISED_LISTENERS` (`docker-compose.yml`, service `kafka`) to the instance's
public DNS name, and open 19092 to that client only.

**No public ports at all?** Keep everything closed except SSH and use a tunnel from your
laptop; then use the same `localhost` URLs as locally (port 80 needs `sudo` on your side):

```bash
sudo ssh -N -i deploy/aws/streamhouse-key.pem ubuntu@<host> \
  -L 80:localhost:80 -L 8084:localhost:8084 -L 8081:localhost:8081 -L 8978:localhost:8978 \
  -L 9001:localhost:9001 -L 8082:localhost:8082 -L 3000:localhost:3000 -L 8090:localhost:8090
```

### Clean up

`deploy/aws/destroy.sh` removes the instance, its disk (all the workshop's data), the
security group and the key pair. The instance costs money for as long as it runs.

---

## Services and endpoints

Replace `localhost` with the instance's address when running on AWS.

### Web UIs

| Service | URL | Credentials | Used in |
|---|---|---|---|
| **Environment homepage** — links to everything below, with live status | http://localhost | — | Start here |
| **Flink SQL editor** | http://localhost:8084 | — | Labs 1–5 |
| Flink Web UI | http://localhost:8081 | — | Labs 1–5 |
| Kafbat UI (Kafka) | http://localhost:8082 | — | Lab 1 |
| CloudBeaver (Trino) | http://localhost:8978 | anonymous; admin `cbadmin` / `Admin123` | Labs 3–4 |
| Lakehouse browser (the Polaris catalog: tables, schema, snapshots, files) | http://localhost:8084/lake | — | Lab 3 |
| MinIO Console | http://localhost:9001 | `admin` / `password` | Lab 3 |
| Trino Web UI | http://localhost:8080 | any username | Lab 4 |
| Grafana — *Order Analytics* | http://localhost:3000 | anonymous admin | Lab 5 |

### Data endpoints

| Endpoint | From the host | Inside the Docker network (what the lab SQL uses) | Credentials |
|---|---|---|---|
| Kafka | `localhost:19092` | `kafka:9092` | — |
| Fluss coordinator | `localhost:9123` | `coordinator-server:9123` | — |
| PostgreSQL — the shop's source database `shop` (`product_catalog`) | `localhost:5432` | `postgres:5432` | `shop_user` / `admin1`; CDC user `cdc_user` / `admin1` |
| PostgreSQL — the data warehouse `dwh` (`revenue_1m`) | `localhost:5433` | `postgres-dwh:5432` | `dwh_user` / `admin1` |
| Iceberg REST catalog (Apache Polaris) | `http://localhost:8181/api/catalog` | `http://polaris:8181/api/catalog` | warehouse `lakehouse`; OAuth client credentials `root` / `s3cr3t`, scope `PRINCIPAL_ROLE:ALL` |
| MinIO S3 API | `http://localhost:9000` | `http://minio:9000` | `admin` / `password` |
| Flink SQL Gateway (REST) | `http://localhost:8083` | `http://sql-gateway:8083` | — |
