#!/usr/bin/env bash
# Runs on the server, as root, for every deploy. IMAGE is the image to run.
set -euo pipefail
cd "$(dirname "$0")"

parameter() {
  aws ssm get-parameter --name "/relayq/$1" --with-decryption --query Parameter.Value --output text
}

curl --fail --silent --show-error --retry 3 --output rds-ca.pem.new \
  https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem
chmod 644 rds-ca.pem.new
mv rds-ca.pem.new rds-ca.pem

# Separate assignments: `set -e` does not notice a failure inside a longer command.
password=$(parameter db-password)
host=$(parameter db-host)
api_key=$(parameter api-key)
domain=$(parameter domain)
public=$(parameter public-dashboard)

umask 077
cat >.env <<END
IMAGE=$IMAGE
DATABASE_URL=postgresql://relayq:$password@$host:5432/relayq?sslmode=verify-full&sslrootcert=/run/rds-ca.pem
API_KEY=$api_key
DOMAIN=$domain
PUBLIC_DASHBOARD=$public
END

bash up.sh
docker image prune --all --force --filter until=168h
