# Private deployment guide

Compose is the verified local path. Terraform and Kubernetes below were validated structurally. No cloud or cluster deployment was performed. Review cost, data retention, secrets and network isolation before any apply. Use only synthetic data until the [hardening requirements](../security/threat-model.md) are met.

## AWS single-host option

The Terraform module expects an existing private subnet with DNS and outbound HTTPS to AWS Systems Manager, S3, GitHub and image/dependency registries. Supply a trusted x86_64 Linux AMI with SSM Agent running, Docker Compose v2, Git, Python 3.12, Bash and OpenSSL. Keep credentials in a short-lived AWS profile. The module creates one host with no public IP or inbound security group rules, encrypted persistent EBS, an instance role and a private versioned S3 bucket. This remains a single failure domain.

Validate from the checkout with no AWS resource creation.

```bash
terraform -chdir=infrastructure/terraform fmt -check
terraform -chdir=infrastructure/terraform init -backend=false
terraform -chdir=infrastructure/terraform validate
```

Only after cost and account approval, configure encrypted state storage, set TF_VAR_region, TF_VAR_private_subnet_id and TF_VAR_ami_id, and review the plan. Keep the plan and state private.

```bash
terraform -chdir=infrastructure/terraform init -reconfigure
terraform -chdir=infrastructure/terraform plan -out=release.tfplan
terraform -chdir=infrastructure/terraform apply release.tfplan
terraform -chdir=infrastructure/terraform output -raw bucket
aws ssm start-session --region "$TF_VAR_region" --target "$(terraform -chdir=infrastructure/terraform output -raw instance_id)"
```

On the host, use a dedicated non-root Docker operator. Set BUCKET to the output and REGION to the chosen region. For a repeatable release check out the reviewed commit before building.

```bash
git clone https://github.com/mehaksharma30/EdgeVault.git
cd EdgeVault
python3 scripts/bootstrap.py
sed -i 's/^EDGEVAULT_OBJECT_BACKEND=.*/EDGEVAULT_OBJECT_BACKEND=s3/' .env
printf 'EDGEVAULT_S3_BUCKET=%s\nAWS_REGION=%s\n' "$BUCKET" "$REGION" >> .env
docker compose up --build -d --wait
docker compose ps
```

The AWS client uses the instance role. An optional EDGEVAULT_S3_ENDPOINT selects a compatible HTTPS service with path-style addressing. For console access use a second local terminal with the Session Manager plugin and the same region.

```bash
aws ssm start-session --region "$TF_VAR_region" --target "$(terraform -chdir=infrastructure/terraform output -raw instance_id)" --document-name AWS-StartPortForwardingSession --parameters '{"portNumber":["3000"],"localPortNumber":["3300"]}'
```

Open the forwarded console on 127.0.0.1 port 3300. Confirm upload and download with a non-sensitive fixture and verify the object in the bucket. Before decommissioning, inventory versioned objects and retained volumes. The module deliberately keeps the root disk after instance termination and refuses to force-delete a nonempty bucket. These resources can continue to incur charges.

## Kubernetes option

Use a fresh checkout and a trusted isolated cluster with a default storage class supporting ReadWriteOnce and ReadWriteMany, hard links, fsGroup and POSIX file permissions. The namespace includes internal services only. Prepare an isolated context with namespace ingress restrictions and encrypted Secrets. The seed script creates a new namespace and uploads local development secrets. Do not point it at an existing production environment.

```bash
python3 scripts/bootstrap.py
for component in control-plane edge-node router; do
  docker build -t "edgevault/$component:local" "services/$component"
done
docker build -t edgevault/dashboard:local dashboard
kubeconform -strict -summary kubernetes/edgevault.yaml
kubectl config current-context
```

For a private kind cluster named edgevault with the required storage installed, load images, seed secrets and deploy as follows. For a remote cluster, substitute images from an approved registry with immutable digests.

```bash
kind load docker-image --name edgevault edgevault/control-plane:local edgevault/edge-node:local edgevault/router:local edgevault/dashboard:local
bash kubernetes/prepare.sh edgevault
kubectl -n edgevault apply -f kubernetes/edgevault.yaml
kubectl -n edgevault wait --for=condition=Available deployment --all --timeout=300s
kubectl -n edgevault port-forward service/dashboard 3300:3000
```

Check all three heartbeats and the Prometheus targets before testing delivery. Per-node TLS and runtime state persist on individual claims. A shared staging claim supports certificate distribution. Replace this local transport with a managed secret delivery service for production.

## Vercel frontend option

Select dashboard as the Next.js project root. Use Node 22, npm ci and npm run build. Configure CONTROL_PLANE_URL and PROMETHEUS_URL as server-only HTTPS origins without trailing paths. Provide protected private connectivity from the runtime to both services first. Set deployment protection and verify login, telemetry and upload size limits on a private preview. Keep the backend, TCP router and workers on persistent infrastructure. Never place bearer credentials in NEXT_PUBLIC variables. If private connectivity is unavailable, use the bundled console over port forwarding.
