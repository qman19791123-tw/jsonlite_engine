#!/usr/bin/env bash
# 需要先啟動引擎： ./jsonlite --config config.example.json --root ./data serve
set -euo pipefail
BASE="${BASE:-http://127.0.0.1:8787}"

curl -fsS -X POST "$BASE/api/schema/ensure" -H 'Content-Type: application/json' -d '{
  "tables": [{
    "name": "articles",
    "columns": ["id","title","content","status","tags"],
    "unique": ["id"],
    "index": ["status"],
    "order": ["id"],
    "text": ["title","content"]
  }]
}' > /dev/null

curl -fsS -X POST "$BASE/api/batch" -H 'Content-Type: application/json' -d '{
  "ops": [
    {"op":"insert","table":"articles","document":{"_id":"c1","id":1,"title":"Hello JSONLite","content":"first","status":1,"tags":["demo"]}},
    {"op":"insert","table":"articles","document":{"_id":"c2","id":2,"title":"Second","content":"world","status":1,"tags":["demo","json"]}}
  ]
}' > /dev/null

curl -fsS -G "$BASE/api/articles" \
  --data-urlencode 'query={"tags":{"$has":"demo"}}' \
  --data-urlencode 'sortBy=id' --data-urlencode 'order=desc' --data-urlencode 'limit=10'

echo
curl -fsS -G "$BASE/api/articles/search" --data-urlencode 'q=JSONLite' --data-urlencode 'limit=5'
echo
curl -fsS -X POST "$BASE/api/batch" -H 'Content-Type: application/json' -d '{"ops":[{"op":"delete","table":"articles","id":"c1"},{"op":"delete","table":"articles","id":"c2"}]}'
echo
