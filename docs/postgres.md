# Running jj-cc-server on PostgreSQL and S3-Compatible Storage

## Summary

jj-cc-server keeps repository metadata (projects, repositories, commits, trees, operations, and workspaces) in [PostgreSQL](https://www.postgresql.org/) when started with `STORE_TYPE=postgres`, and keeps file contents in S3-compatible object storage when started with `BLOB_STORE=s3`. The pairing runs wherever PostgreSQL 17 and an S3-compatible store such as [MinIO](https://min.io/) or Amazon S3 are available, and several server replicas can share one database and one bucket.

Start with the local stack below to see it working, then point the same server image at your own database and bucket.

## Start a Local Stack

The repository ships a ready-made stack: PostgreSQL 17, MinIO, and jj-cc-server on `127.0.0.1:8080`, with the observability endpoints on `127.0.0.1:50052`. Run it from a checkout of this repository.

With Docker and the Compose plugin, no Rust toolchain is needed:

```bash
docker compose --profile postgres up -d --build
docker compose --profile smoke run --rm smoke
```

With a Rust toolchain:

```bash
cargo xtask up postgres
cargo xtask smoke
```

The smoke test creates a repository, writes two commits, clones the repository into a second workspace, and round-trips it through Git export and import. To work with the server from your own terminal, build the jj client and set `SERVER` as in [With Rust](../README.md#with-rust), then follow [Your First Cloud Repository](../README.md#your-first-cloud-repository).

To stop the stack, run `docker compose --profile postgres down -v` or `cargo xtask down`.

## Use Your Own Database and Bucket

Create an empty PostgreSQL database and an S3 bucket, then start the server image with these settings. The server creates its tables on first start.

| Setting | Example | Meaning |
| :--- | :--- | :--- |
| `STORE_TYPE` | `postgres` | Keep metadata in PostgreSQL. |
| `POSTGRES_URL` | `postgres://user:password@db.example.com:5432/commit_cloud?sslmode=verify-full` | Connection URL. `DATABASE_URL` is read when `POSTGRES_URL` is unset. |
| `BLOB_STORE` | `s3` | Keep file contents in S3-compatible storage. |
| `S3_BUCKET` | `jj-blobs` | Bucket name. |
| `S3_REGION` | `us-east-1` | Bucket region. |
| `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | | Credentials. `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` are read when these are unset. |
| `S3_ENDPOINT` | `http://minio:9000` | Only for stores other than Amazon S3. |
| `S3_PATH_STYLE` | `true` | Only for stores that need path-style addressing, such as MinIO. |
| `S3_AUTO_CREATE_BUCKET` | `true` | Optional. Create the bucket when it is missing. |
| `JJ_CC_SERVER_AUTH_TOKEN` | a long random string | Bearer token that clients send by setting `JJ_CC_AUTH_TOKEN`. |

Keep the database URL and the secret key out of command-line arguments, so they do not show up in process listings. Set them in your shell, or in a file passed with `--env-file`, and forward them by name:

```bash
docker run -d --name jj-cc-server -p 127.0.0.1:8080:8080 \
  -e STORE_TYPE=postgres \
  -e POSTGRES_URL \
  -e BLOB_STORE=s3 -e S3_BUCKET=jj-blobs -e S3_REGION=us-east-1 \
  -e S3_ACCESS_KEY_ID -e S3_SECRET_ACCESS_KEY \
  -e JJ_CC_SERVER_AUTH_TOKEN \
  jj-cc-server:local
```

`-e NAME` without a value copies that variable from your shell. Build the image first with `docker build --target server -t jj-cc-server:local .` from a checkout of this repository.

## Run It on Kubernetes

[deploy/k8s/postgres.yaml](../deploy/k8s/postgres.yaml) runs the same local stack as one pod, and `cargo xtask up k8s-postgres` applies it to a local `kind` cluster or to Podman. For a multi-replica deployment against an existing PostgreSQL service and bucket, start from [deploy/k8s/gcp/gke-substrate-postgres.yaml](../deploy/k8s/gcp/gke-substrate-postgres.yaml).

## Before Production

Read [PostgreSQL Operational Guidance](development-and-deployment.md#postgresql-operational-guidance) in the Developer and Deployment Guide. It covers TLS verification for database connections, how long-running transactions on a shared PostgreSQL cluster delay commit sync, and what to expect after a logical backup and restore. The same guide lists the server's authentication options and every PostgreSQL and S3 flag.
