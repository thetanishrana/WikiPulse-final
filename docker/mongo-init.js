// Indexes from docs/CONTRACTS.md section 4. Idempotent.
const wp = db.getSiblingDB("wikipulse");
wp.alerts.createIndex({ run_id: 1, alert_id: 1 }, { unique: true });
wp.alerts.createIndex({ window_end: 1 });
print("indexes: " + JSON.stringify(wp.alerts.getIndexes().map(i => i.name)));
