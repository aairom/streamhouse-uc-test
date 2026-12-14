#!/bin/sh
# SeaweedFS all-in-one (master + volume + filer + S3 gateway) with one S3 identity taken from the environment.
# Credentials come from compose (.env: S3_ACCESS_KEY / S3_SECRET_KEY); nothing is stored in this file.
set -eu
: "${S3_ACCESS_KEY:?S3_ACCESS_KEY is required}"
: "${S3_SECRET_KEY:?S3_SECRET_KEY is required}"
CONF=/tmp/seaweedfs-s3.json
cat > "$CONF" <<EOF
{"identities":[{"name":"streamhouse","credentials":[{"accessKey":"${S3_ACCESS_KEY}","secretKey":"${S3_SECRET_KEY}"}],
"actions":["Admin","Read","Write","List","Tagging"]}]}
EOF
exec weed server -dir=/data -ip="${SEAWEED_HOST:-seaweedfs}" -ip.bind=0.0.0.0 -master.volumeSizeLimitMB=256 -volume.max=30 \
  -filer -s3 -s3.port=8333 -s3.config="$CONF"
