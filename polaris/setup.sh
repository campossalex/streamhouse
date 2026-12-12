#!/bin/sh
# polaris/setup.sh — run once by the polaris-setup container (docker-compose.yml).
#
# 1. Logs in as the root principal (OAuth client credentials, the same ones every engine
#    uses) and gets a bearer token.
# 2. Creates the catalog `lakehouse` on s3://warehouse/lakehouse in MinIO. A second run
#    gets 409 Conflict, which is fine.
# 3. Grants CATALOG_MANAGE_CONTENT to the catalog's catalog_admin role, which the root
#    principal holds through service_admin: without it root could manage the catalog but
#    not create namespaces or tables in it.
#
# stsUnavailable=true: MinIO's STS is not used, so Polaris vends no credentials and each
# engine reads and writes MinIO with its own static keys (admin/password).

set -eu

POLARIS=http://polaris:8181
CLIENT_ID=root
CLIENT_SECRET=s3cr3t

TOKEN=$(curl -sS --fail-with-body "$POLARIS/api/catalog/v1/oauth/tokens" \
  -d grant_type=client_credentials -d client_id=$CLIENT_ID -d client_secret=$CLIENT_SECRET \
  -d scope=PRINCIPAL_ROLE:ALL | sed -n 's/.*"access_token" *: *"\([^"]*\)".*/\1/p')
[ -n "$TOKEN" ] || { echo "Could not get a token from Polaris." >&2; exit 1; }

status=$(curl -sS -o /tmp/create.out -w '%{http_code}' "$POLARIS/api/management/v1/catalogs" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{
    "catalog": {
      "name": "lakehouse",
      "type": "INTERNAL",
      "properties": { "default-base-location": "s3://warehouse/lakehouse" },
      "storageConfigInfo": {
        "storageType": "S3",
        "allowedLocations": ["s3://warehouse/lakehouse"],
        "endpoint": "http://minio:9000",
        "pathStyleAccess": true,
        "stsUnavailable": true,
        "region": "us-east-1"
      }
    }
  }')
case "$status" in
  201) echo "Catalog lakehouse created." ;;
  409) echo "Catalog lakehouse already exists." ;;
  *)   echo "Creating the catalog failed with HTTP $status:" >&2; cat /tmp/create.out >&2; exit 1 ;;
esac

curl -sS --fail-with-body -X PUT \
  "$POLARIS/api/management/v1/catalogs/lakehouse/catalog-roles/catalog_admin/grants" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}}'
echo "Polaris catalog lakehouse ready."
