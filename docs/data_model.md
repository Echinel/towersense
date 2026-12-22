# TowerSense data model

| Table | One row is | Columns | Rows |
|---|---|---|---|
| towers | one tower | tower_id, province, city, suburb, technology | 500 |
| subscribers | one customer | subscriber_id, province, plan_type, signup_date | 50,000 |
| sessions | one network session | session_id, subscriber_id, tower_id, start_time, duration_seconds, data_mb, signal_dbm, dropped | about 1,000,000 per batch |
| complaints | one complaint | complaint_id, subscriber_id, created_at, complaint_text | 2,000 per batch |

## Cleaning rules
| Problem | Action |
|---|---|
| Duplicate session_id | Keep one copy |
| Negative duration | Send to quarantine |
| Unknown tower_id | Send to quarantine |
| Missing signal_dbm | Keep the row, leave the value empty and flag it |