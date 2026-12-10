# AWS Setup Checklist

## 1. S3
1. Create a private bucket, for example `finstream-lakehouse-dev`, in `us-east-1`.
2. Block all public access.
3. Enable default SSE-S3 encryption.
4. Pipeline prefixes: `raw/`, `processed/`, `quarantine/`.

## 2. IAM Instance Profile
1. Create role `FinStreamEC2LakehouseRole`; trusted principal is `ec2.amazonaws.com`.
2. Attach `infra/iam_ec2_policy.json` after replacing `finstream-lakehouse-dev` with the actual bucket name.
3. Create instance profile `FinStreamEC2LakehouseProfile` and attach the role.
4. Attach the profile to EC2. Do not store AWS access keys in `.env` or source control.

## 3. VPC Security Groups
- EC2 security group: inbound SSH from your IP only, optional HTTPS 443 for egress not restricted.
- RDS security group: inbound PostgreSQL TCP `5432` with source **EC2 security group ID**, never `0.0.0.0/0`.
- Both resources must be in the same VPC or have working VPC routing/DNS.

## 4. PostgreSQL RDS
1. Engine PostgreSQL 15 or 16.
2. Free-tier template, `db.t3.micro`, 20 GB gp2/gp3.
3. Public access **No**.
4. Set initial database `finstream`, master user `finstream_admin`, and SSL-capable private host.
5. After launch, copy the endpoint and set `RDS_HOST`, `RDS_PORT`, `RDS_DB`, `RDS_USER`, `RDS_PASSWORD` in `.env`.

## 5. EC2
1. Ubuntu 22.04 or Amazon Linux 2023, `t3.medium`.
2. Attach `FinStreamEC2LakehouseProfile` and EC2 security group.
3. Install Java 11, Python 3.11, PostgreSQL client, and dependencies:

```bash
sudo apt update
sudo apt install -y openjdk-11-jdk python3 python3-pip postgresql-client
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

4. Download the PostgreSQL JDBC driver to `/opt/jdbc/postgresql.jar`, set `POSTGRES_JDBC_JAR`, and run `./run_pipeline.sh` with `ENV_MODE=aws`.
