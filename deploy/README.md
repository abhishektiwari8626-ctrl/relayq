# Deploying to AWS

One small server runs Docker Compose with the API, two workers and Caddy for HTTPS.
PostgreSQL runs on RDS in private subnets that only the server can reach. Terraform
describes all of it, and pushing to `main` deploys.

**Nothing here has been created yet. The first `terraform apply` starts to cost money.**

| Per month in us-east-1, list prices of December 2026 | USD |
|---|---|
| Database: db.t4g.micro, 20 GB | 14.00 |
| Server: t4g.micro, 12 GB | 7.10 |
| Public IPv4 address | 3.65 |
| **Total**, before tax and traffic | **about 25** |

## First time

You need [Terraform](https://developer.hashicorp.com/terraform/install), the
[AWS CLI](https://aws.amazon.com/cli/) signed in to your account, and the
[GitHub CLI](https://cli.github.com/).

1. Create everything. The budget alert comes first, because everything that costs money
   waits for it. AWS mails you when half of the budget is spent, and when the month is on
   its way to exceed it. It does not stop anything.

   ```
   cd deploy/terraform
   terraform init
   terraform apply -var budget_email=you@example.com
   ```

   With your own domain, add `-var domain=hooks.example.com` and point its DNS A record to
   the output `address`. Without one you get a name under sslip.io. That is fine for a
   first look, but many people share its limit for new certificates.

2. Tell GitHub where to deploy. These are not secrets:

   ```
   terraform output -json github_variables | jq -r 'to_entries[] | "\(.key) \(.value)"' |
     while read -r name value; do gh variable set "$name" --body "$value"; done
   ```

3. Deploy: `gh workflow run CI --ref main`. After this, every push to `main` does it.

4. Open the output `url`. The output `read_api_key` is the command that prints the key.

## Remove everything

```
terraform destroy -var budget_email=you@example.com
```

This deletes the database and its backups too.

## What a deploy does

1. All tests pass. One job rehearses this very deploy (see below).
2. GitHub proves to AWS which repository and branch it is, and gets access for an hour. No
   AWS key is stored anywhere. Pull requests and other branches are refused.
3. The image is pushed under its commit id.
4. GitHub may run exactly one command on the server, and its only input is a commit id.
5. The migrations run while the old version is still working.
6. The old workers get SIGTERM. They stop taking jobs and have 20 seconds to finish. Caddy
   lets requests wait while the API restarts.

## Rehearse it without AWS

```
uv run python deploy/rehearse.py
```

This runs the same image, the same Compose file and the same commands on your machine. It
deploys while events come in and webhooks are being delivered, then checks that every
event arrived once and that no job was cut off.

## Safety

- The database has no public address and accepts only encrypted connections.
- There is no SSH. For a shell, use `aws ssm start-session --target INSTANCE_ID`.
- The server's credentials need IMDSv2 and cannot be reached from the containers. Outgoing
  traffic is limited to port 443 and the database. Both also protect against webhooks that
  aim at internal addresses.
- Passwords are made by Terraform, stored in Parameter Store, and never written to its
  state.
- `/metrics` answers 404 from outside.
- `terraform test` checks these rules, and CI runs it.

## Choices that keep it cheap

One server and one database, so either one failing stops the service until AWS restarts it.
Jobs are kept in the database and continue afterwards. Backups go back one day, which is all
that accounts on the free plan may have. Deletion protection is off, so that
`terraform destroy` works. Change these four before real customers depend on it.
