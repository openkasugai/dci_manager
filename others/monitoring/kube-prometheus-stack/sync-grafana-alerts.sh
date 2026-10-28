#!/usr/bin/env bash
set -euo pipefail

# ===== 0) Variables =====
A_URL="http://localhost:30100" # Grafana-A endpoint URL
B_URL="http://localhost:30001" # Grafana-B endpoint URL
A_TOKEN="Bearer dummy-grafana-a-token" # API token for Grafana-A
B_TOKEN="Bearer dummy-grafana-b-token" # API token for Grafana-B

ORG_A=()
ORG_B=()

# ===== 1) Fetch all rules from A =====
RULES_JSON="$(curl -fsS -H "Authorization: ${A_TOKEN}" "${ORG_A[@]}" \
  "${A_URL}/api/v1/provisioning/alert-rules")"

# Simple check to ensure the response is a JSON array
if ! echo "${RULES_JSON}" | jq -e 'type=="array"' >/dev/null 2>&1; then
  echo "ERROR: Rules fetched from A are not a JSON array. Response:"
  echo "${RULES_JSON}" | head -200
  exit 1
fi

# ===== 2) PUT rule groups to B by folder UID × group name =====
echo "${RULES_JSON}" \
| jq -r '[.[] | {f:(.folderUid // .folderUID), g:.ruleGroup}] | unique | .[] | "\(.f)\t\(.g)"' \
| while IFS=$'\t' read -r FOLDER RULEGROUP; do
  echo ">> group target: folder=${FOLDER}, group=${RULEGROUP}"

  # --- If the folder does not exist on B, fetch the title from A and create it with the same name
  FOLDER_CODE=$(curl -s -o /dev/null -w "%{http_code}" \
    -H "Authorization: ${B_TOKEN}" "${ORG_B[@]}" \
    "${B_URL}/api/folders/${FOLDER}")

  if [ "${FOLDER_CODE}" != "200" ]; then
    # 1) Fetch folder information from A (inherit the title)
    #    /api/folders/:uid is available on A as well
    #    (General is not exposed via API, but UID-based folders are supported)
    A_FOLDER_JSON="$(curl -fsS -H "Authorization: ${A_TOKEN}" "${ORG_A[@]}" \
      "${A_URL}/api/folders/${FOLDER}" || true)"

    # If the UID does not exist on A, this will be empty, so fall back to UID as title
    A_FOLDER_TITLE="$(echo "${A_FOLDER_JSON}" | jq -r '.title // empty' || true)"
    TITLE_TO_USE="${A_FOLDER_TITLE:-${FOLDER}}"

    echo "   creating folder on B: uid=${FOLDER}, title=${TITLE_TO_USE}"
    curl -fsS -D- \
      -H "Authorization: ${B_TOKEN}" "${ORG_B[@]}" \
      -H "Content-Type: application/json" \
      -X POST --data "$(jq -n --arg uid "$FOLDER" --arg t "$TITLE_TO_USE" '{uid:$uid, title:$t}')" \
      "${B_URL}/api/folders" | cat
  fi

  # --- Extract rules for this folder × group and remove prohibited/unnecessary fields
  GROUP_RULES="$(echo "${RULES_JSON}" | jq --arg f "$FOLDER" --arg g "$RULEGROUP" '
    [ .[] | select((.folderUid // .folderUID)==$f and .ruleGroup==$g)
      | del(
          .id, .orgID, .folderUID, .folderUid, .folderId, .folderTitle, .orgId,
          .ruleGroup, .updated, .created, .version, .updatedBy, .createdBy,
          .provenance, .notification_settings, .record
        )
      | .annotations = (.annotations // {})
      | .labels       = (.labels       // {})
    ]')"

  # Skip empty groups
  if [ "$(echo "${GROUP_RULES}" | jq 'length')" -eq 0 ]; then
    echo "   skip: rules=0"
    continue
  fi

  # --- URL-encode the group name (path component)
  GROUP_ENC="$(jq -rn --arg s "$RULEGROUP" '$s|@uri')"

  # --- Payload for group PUT (name + interval(seconds) + rules)
  PAYLOAD="$(jq -n --arg name "$RULEGROUP" --argjson interval 60 --argjson rules "${GROUP_RULES}" \
    '{name: $name, interval: $interval, rules: $rules}')"

  echo "   PUT group: /api/v1/provisioning/folder/${FOLDER}/rule-groups/${GROUP_ENC}"
  curl -fsS -D- -o /tmp/b_group_resp.json \
    -H "Authorization: ${B_TOKEN}" "${ORG_B[@]}" \
    -H "Content-Type: application/json" \
    -H "X-Disable-Provenance: true" \
    -X PUT --data "${PAYLOAD}" \
    "${B_URL}/api/v1/provisioning/folder/${FOLDER}/rule-groups/${GROUP_ENC}" | sed 's/^/   resp: /'
  echo "   body:"; sed 's/^/   body: /' /tmp/b_group_resp.json
done

# ========== ### ADD Step-3: Delete rules from B that were removed from A (diff-based cleanup) ==========
# Fetch all rules from A and B
A_ALL="$(curl -fsS -H "Authorization: ${A_TOKEN}" "${ORG_A[@]}" \
  "${A_URL}/api/v1/provisioning/alert-rules")"
B_ALL="$(curl -fsS -H "Authorization: ${B_TOKEN}" "${ORG_B[@]}" \
  "${B_URL}/api/v1/provisioning/alert-rules")"

# Normalize UID lists
A_UIDS="$(echo "$A_ALL" | jq -r '.[].uid' | sort)"
B_UIDS="$(echo "$B_ALL" | jq -r '.[].uid' | sort)"

# Extract UIDs that exist only in B (considered deleted from A)
TO_DELETE="$(comm -13 <(echo "$A_UIDS") <(echo "$B_UIDS") || true)"

if [ -z "${TO_DELETE}" ]; then
  echo "$(date '+%F %T') delete-diff: no differences (B is in sync with A)"
else
  echo "${TO_DELETE}" | while read -r RULE_UID; do
    [ -z "${RULE_UID}" ] && continue
    echo "$(date '+%F %T') delete-diff: deleting from B uid=${RULE_UID}"
    curl -fsS -X DELETE \
      -H "Authorization: ${B_TOKEN}" "${ORG_B[@]}" \
      "${B_URL}/api/v1/provisioning/alert-rules/${RULE_UID}" >/dev/null
  done
fi

echo "$(date '+%F %T') synchronization completed via group PUT"
