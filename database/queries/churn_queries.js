print("=== Collection sizes ===");
print("customers          :", db.customers.countDocuments());
print("churn_analytics    :", db.churn_analytics.countDocuments());
print("churn_time_windows :", db.churn_time_windows.countDocuments());

print("\n=== No duplicates: documents vs distinct customer ids ===");
print(db.customers.countDocuments(), "docs /", db.customers.distinct("customer_id").length, "distinct ids");

print("\n=== Overall churn rate ===");
printjson(db.churn_analytics.findOne(
  { _id: "overall:All customers" },
  { _id: 0, total_customers: 1, churned_customers: 1, active_customers: 1, churn_rate_pct: 1, updated_at: 1 }
));

print("\n=== Churn rate by contract type ===");
db.churn_analytics.find(
  { dimension: "contract_type" },
  { _id: 0, group_value: 1, total_customers: 1, churn_rate_pct: 1 }
).sort({ churn_rate_pct: -1 }).forEach(printjson);

print("\n=== Top 5 locations by churn rate (min 20 customers) ===");
db.churn_analytics.find(
  { dimension: "location", total_customers: { $gte: 20 } },
  { _id: 0, group_value: 1, total_customers: 1, churn_rate_pct: 1 }
).sort({ churn_rate_pct: -1 }).limit(5).forEach(printjson);

print("\n=== Daily churn trend ===");
db.churn_time_windows.find(
  { window_type: "churn_trend" },
  { _id: 0, window_start: 1, total_customers: 1, churned_customers: 1, churn_rate_pct: 1 }
).sort({ window_start: 1 }).forEach(printjson);

print("\n=== Same answer computed directly from the customers collection ===");
db.customers.aggregate([
  { $group: { _id: "$contract_type", customers: { $sum: 1 }, churned: { $sum: "$churn_flag" } } },
  { $project: { customers: 1, churned: 1, churn_rate_pct: { $round: [{ $multiply: [{ $divide: ["$churned", "$customers"] }, 100] }, 2] } } },
  { $sort: { churn_rate_pct: -1 } }
]).forEach(printjson);

print("\n=== Lookup one customer ===");
printjson(db.customers.findOne(
  { churn_status: "Yes" },
  { customer_name: 1, age: 1, location: 1, contract_type: 1, monthly_charges: 1, churn_date: 1, age_group: 1, support_category: 1 }
));
