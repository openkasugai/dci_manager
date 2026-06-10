#!/bin/bash

# Argument checking
if [ "$#" -lt 3 ]; then
  echo "Usage: $0 <sleep_interval> <PROM_URL> [label=value...]"
  exit 1
fi

SLEEP_INTERVAL="$1"
PROM_URL="$2"
shift 2

# Concatenate the remaining arguments as labels
LABELS=""
for LABEL in "$@"; do
  if [ -z "$LABELS" ]; then
    LABELS="$LABEL"
  else
    LABELS+=", $LABEL"
  fi
done

# Enclose the label values in double quotes
LABELS=$(echo "$LABELS" | sed 's/=\([^,]*\)/="\1"/g')

while true; do
  TS=$(curl -s -g --data-urlencode "query=timestamp(scrape_samples_scraped{$LABELS})" \
        http://$PROM_URL/api/v1/query \
        | jq -r '.data.result[0].value[1]')
  if [[ $TS != "null" ]]; then
    DATE=$(date -d "@$TS" '+%Y-%m-%d %H:%M:%S')
    echo "Scraped at: $DATE labels={$LABELS}"
  else
    echo "No data returned for labels={$LABELS}"
  fi
  sleep "$SLEEP_INTERVAL"
done
