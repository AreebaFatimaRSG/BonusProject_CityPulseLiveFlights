#!/bin/sh
# cron ko environment variables nahi milte, is liye unhein file mein save karte hain
printenv | grep -E '^(OPENSKY|RABBIT|PG_)' | sed "s/^\([^=]*\)=\(.*\)$/export \1='\2'/" > /app/env.sh

# har 5 minute baad ingestor chalao
echo "*/5 * * * * root . /app/env.sh; cd /app && /usr/local/bin/python ingestor.py >> /proc/1/fd/1 2>&1" > /etc/cron.d/ingestor
chmod 0644 /etc/cron.d/ingestor

# start hote hi ek dafa chala do, phir cron ko sambhalne do
cd /app && python ingestor.py
exec cron -f