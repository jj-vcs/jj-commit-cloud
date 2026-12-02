# Running jj-cc-server on Google Cloud

## Summary

On Google Cloud, jj-cc-server keeps repository metadata in [Cloud Spanner](https://cloud.google.com/spanner) and file contents in [Cloud Storage](https://cloud.google.com/storage). The server itself runs on Cloud Run, on a Compute Engine VM, or on GKE. `cargo xtask up` creates the database, the bucket, the container image, and the compute target in one command, and `cargo xtask down` tears the deployment down.

To set up Cloud Spanner by hand and see the expected output of every step, follow [Running the Server on Cloud Spanner](spanner.md).

## Before You Start

* A Google Cloud project with billing enabled. Cloud Spanner and the compute target bill for as long as they exist, so tear the deployment down when you finish.
* The [gcloud CLI](https://cloud.google.com/sdk/docs/install), signed in with `gcloud auth login` to an account that can create resources in that project.
* A Rust toolchain from [rustup](https://rustup.rs), a C compiler (`sudo apt-get install build-essential` on Debian and Ubuntu), and a checkout of this repository. `cargo xtask` is a helper program in this repository; you run it, and do not need to read or write Rust.
* For GKE only: `kubectl` and the `gke-gcloud-auth-plugin` (`gcloud components install kubectl gke-gcloud-auth-plugin`).

## Deploy

Pick one compute target:

```bash
export PROJECT_ID="your-gcp-project-id"

# Cloud Run: serverless, callers authenticate with Google Cloud IAM.
cargo xtask up cloud-run --project "$PROJECT_ID" --region us-central1

# Compute Engine: one VM, reached through a private IAP tunnel with a bearer token.
cargo xtask up gce --project "$PROJECT_ID" --region us-central1

# GKE Autopilot: a cluster with Workload Identity, reached through a port-forward with a bearer token.
cargo xtask up gke --project "$PROJECT_ID" --region us-central1
```

Adding `--peer-region europe-west1` to the Cloud Run or Compute Engine command deploys a second server and bucket in that region against the same Cloud Spanner database.

To try jj-commit-cloud in your own project, use the OpenTofu setup in [deploy/gcp/tofu](../deploy/gcp/tofu/README.md): `deploy/gcp/tofu/up.sh --project "$PROJECT_ID"` creates a Compute Engine server with its own network and image build account, and `deploy/gcp/tofu/down.sh` removes it. Its README walks through the smoke test and hands-on scenarios, lists what works today, and compares it with `cargo xtask up gce`.

## Check That It Works

```bash
cargo xtask smoke
```

The smoke test reads the address and credentials of the deployment that `cargo xtask up` recorded, creates a repository, writes two commits, clones the repository into a second workspace, and round-trips it through Git export and import.

## Tear Down

```bash
# Remove the compute target and keep the database and bucket:
cargo xtask down

# Remove the database and bucket that `up` created as well:
cargo xtask down --purge
```

The Cloud Spanner instance keeps billing after a plain `cargo xtask down`. Use `--purge` when you are done with the data, and delete the instance yourself if it existed before `cargo xtask up`.

## More Detail

[Deploying to Google Cloud and Spanner Omni](development-and-deployment.md#deploying-to-google-cloud-and-spanner-omni) in the Developer and Deployment Guide describes what each target creates, the IAM roles that Cloud Build needs, how each target authenticates callers, where to terminate TLS, and how to run against Spanner Omni. The design behind the Cloud Spanner tables and cross-region Cloud Storage reads is in [Cloud Spanner and Cloud Storage Architecture](spanner-and-gcs-design.md).
