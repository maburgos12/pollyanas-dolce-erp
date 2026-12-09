#!/bin/sh
# Dedicated authorized_keys restrict+command transport. Stdin is JSON only.
set -eu
case "${SSH_ORIGINAL_COMMAND-}" in
  claim|reports|authorize|finish|status) action="$SSH_ORIGINAL_COMMAND" ;;
  *) printf '%s\n' '{"error":"invalid_request"}'; exit 64 ;;
esac
cd /opt/pastelerias-erp
exec /usr/bin/docker compose exec -T web python manage.py point_excel_job "$action"
