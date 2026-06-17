# Databricks Lakebase vs Snowflake Postgres — Cost Calculator

## Input Parameters

| Parameter | Symbol | Example Value |
|---|---|---|
| Number of concurrent agents | `N_agents` | 50 |
| Queries per hour per agent | `Q_per_hour` | 120 |
| Average session duration (hours) | `T_session` | 0.5 |
| Sessions per agent per day | `S_per_day` | 8 |
| Storage per agent (GB) | `storage_gb` | 0.1 |
| Hours of active usage per day | `H_active` | 12 |
| Days per month | `D_month` | 30 |

---

## Snowflake Postgres Pricing (Official, May 2026)

### Compute — Credits per Hour

| Instance Size | Cores | Memory | AWS (cr/hr) | Azure (cr/hr) | HA (AWS) | HA (Azure) |
|---|---|---|---|---|---|---|
| BURST_XS | 2 | 1 GB | 0.0068 | — | 0.0136 | — |
| BURST_S | 2 | 2 GB | 0.0136 | 0.0144 | 0.0272 | 0.0288 |
| BURST_M | 2 | 4 GB | 0.0272 | 0.0288 | 0.0544 | 0.0576 |
| STANDARD_M | 1 | 4 GB | 0.0356 | 0.0376 | 0.0712 | 0.0752 |
| STANDARD_L | 2 | 8 GB | 0.0712 | 0.0752 | 0.1424 | 0.1504 |
| STANDARD_XL | 4 | 16 GB | 0.1424 | 0.1504 | 0.2848 | 0.3008 |
| STANDARD_2XL | 8 | 32 GB | 0.2848 | 0.3008 | 0.5696 | 0.6016 |
| STANDARD_4XL | 16 | 64 GB | 0.5696 | 0.6016 | 1.1392 | 1.2032 |
| STANDARD_8XL | 32 | 128 GB | 1.1392 | 1.2032 | 2.2784 | 2.4064 |
| STANDARD_12XL | 48 | 192 GB | 1.7088 | 1.8048 | 3.4176 | 3.6096 |
| STANDARD_24XL | 96 | 384 GB | 3.4176 | 3.6096 | 6.8352 | 7.2192 |
| HIGHMEM_L | 2 | 16 GB | 0.1024 | 0.1088 | 0.2048 | 0.2176 |
| HIGHMEM_XL | 4 | 32 GB | 0.2048 | 0.2176 | 0.4096 | 0.4352 |
| HIGHMEM_2XL | 8 | 64 GB | 0.4096 | 0.4352 | 0.8192 | 0.8704 |
| HIGHMEM_4XL | 16 | 128 GB | 0.8192 | 0.8704 | 1.6384 | 1.7408 |
| HIGHMEM_8XL | 32 | 256 GB | 1.6384 | 1.7408 | 3.2768 | 3.4816 |
| HIGHMEM_12XL | 48 | 384 GB | 2.4576 | 2.6112 | 4.9152 | 5.2224 |
| HIGHMEM_16XL | 64 | 512 GB | 3.2768 | 3.4816 | 6.5536 | 6.9632 |
| HIGHMEM_24XL | 96 | 768 GB | 4.9152 | 5.2224 | 9.8304 | 10.4448 |
| HIGHMEM_32XL | 128 | 1 TB | 6.5536 | 6.9632 | 13.1072 | 13.9264 |
| HIGHMEM_48XL | 192 | 1.5 TB | 9.8304 | 10.4448 | 19.6608 | 20.8896 |

### Credit Pricing (On Demand, US East)

| Cloud | Standard | Enterprise | Business Critical |
|---|---|---|---|
| AWS | $2.00 | $3.00 | $4.00 |
| Azure | $2.00 | $3.00 | $4.00 |

### Storage

- **Postgres storage**: $30/TB/month (On Demand, US regions)
- Billed on allocated capacity (not compressed data)
- Max 100 GB per Burstable instance, up to 2 TB for Standard/HighMem

### Key Billing Rules

- **1-minute minimum** on start/resume (then per-second)
- **No charge when suspended** (but suspended = cold start on resume)
- No per-connection or per-database charges
- No scale-to-zero (instance runs continuously while READY)

---

## Databricks Lakebase Pricing (Public, May 2026)

### Compute

| Parameter | Value |
|---|---|
| Billing unit | DBU (per second) |
| Estimated DBU rate | ~$0.55/DBU (varies by region/contract) |
| Compute Unit (CU) | 1 CU = 2 GB memory |
| Autoscaling range | 1–32 CU (configurable min/max) |
| Max min-to-max spread | 8 CU |
| Scale-to-zero | Yes (configurable idle timeout) |
| Tier required | Premium only |

### Storage

| Parameter | Value |
|---|---|
| Billing unit | DSU (Databricks Storage Unit) |
| Estimated rate | ~15 DBU/GB-month |
| Max instance size | 2 TB |

### Promotions

- **50% discount on Azure** until January 31, 2027
- Committed-use contracts reduce per-DBU rate

### Key Billing Rules

- Per-second granularity
- Scale-to-zero eliminates compute when idle
- No separate VM/infrastructure bill (bundled into DBU rate)
- No per-connection charges (max 1,000 concurrent connections)

---

## Cost Formulas

### Snowflake Postgres — Monthly Cost

```
Instance hours/month = N_instances × 24 × D_month
                     = N_instances × 720

Compute cost = Instance_hours × credits_per_hour × $/credit

Storage cost = total_storage_TB × $30/month

Monthly total = Compute_cost + Storage_cost
```

**Example (2× BURST_S on AWS, Enterprise, 10 GB storage):**
```
Compute = 2 instances × 720 hr × 0.0136 cr/hr × $3.00/cr = $58.75/month
Storage = 0.01 TB × $30 = $0.30/month
Total   = $59.05/month
```

### Databricks Lakebase — Monthly Cost

```
Active compute hours = N_agents × T_session × S_per_day × D_month

DBU consumption = Active_hours × CU_used × DBU_per_CU_hour
                 (Note: DBU/CU-hour rate not publicly documented;
                  estimate ~0.5-1.0 DBU per CU-hour based on community reports)

Compute cost = Total_DBUs × $0.55/DBU

Storage cost = total_storage_GB × 15 DBU/GB-month × $0.55/DBU

Monthly total = Compute_cost + Storage_cost
```

**Example (50 agents, 0.5hr sessions, 8/day, 2 CU average, 5 GB storage):**
```
Active hours = 50 × 0.5 × 8 × 30 = 6,000 CU-hours
DBUs         = 6,000 × 0.75 (est.) = 4,500 DBUs
Compute cost = 4,500 × $0.55 = $2,475/month
Storage cost = 5 GB × 15 DBU × $0.55 = $41.25/month
Total        = $2,516.25/month
```

---

## Side-by-Side Comparison Scenarios

### Scenario 1: Light workload (10 agents, low concurrency)

| | Snowflake Postgres | Databricks Lakebase |
|---|---|---|
| Config | 1× BURST_S (always on) | 2 CU min, scale-to-zero (15 min) |
| Active hours/day | 12 | 12 (scales to zero overnight) |
| Compute/month | 720 hr × 0.0136 × $3 = **$29.38** | ~750 DBU × $0.55 = **$412.50** |
| Storage (1 GB) | $0.03 | $8.25 |
| **Monthly total** | **~$29** | **~$421** |
| **Notes** | Always on, instant response | Pays only for active time, but higher per-hour rate |

### Scenario 2: Medium workload (50 agents, business hours)

| | Snowflake Postgres | Databricks Lakebase |
|---|---|---|
| Config | 2× STANDARD_L (always on) | 4 CU min, 8 CU max, scale-to-zero |
| Active hours/day | 12 | 12 |
| Compute/month | 2 × 720 × 0.0712 × $3 = **$307.58** | ~4,500 DBU × $0.55 = **$2,475** |
| Storage (10 GB) | $0.30 | $82.50 |
| **Monthly total** | **~$308** | **~$2,558** |

### Scenario 3: Heavy workload (200 agents, 24/7)

| | Snowflake Postgres | Databricks Lakebase |
|---|---|---|
| Config | 4× STANDARD_XL (always on) | 16 CU min, 32 CU max, always active |
| Active hours/day | 24 | 24 |
| Compute/month | 4 × 720 × 0.1424 × $3 = **$1,230.34** | ~20,000 DBU × $0.55 = **$11,000** |
| Storage (50 GB) | $1.50 | $412.50 |
| **Monthly total** | **~$1,232** | **~$11,413** |

### Scenario 4: Bursty/dev workload (5 agents, 2 hours/day)

| | Snowflake Postgres | Databricks Lakebase |
|---|---|---|
| Config | 1× BURST_S (always on) | 1 CU, scale-to-zero (5 min) |
| Active hours/day | 2 (but pays for 24) | 2 (zero cost other 22 hours) |
| Compute/month | 720 × 0.0136 × $3 = **$29.38** | ~100 DBU × $0.55 = **$55** |
| Storage (0.5 GB) | $0.015 | $4.13 |
| **Monthly total** | **~$29** | **~$59** |
| **With Azure promo** | — | **~$30** |

---

## Cost Crossover Analysis

### When Snowflake Postgres wins (always-on is cheaper)

- **High utilization** (>4 hours/day active per instance)
- **Many concurrent sessions** (amortized across same instance)
- **Predictable workloads** where instances run near-full
- **Cost per query is near-zero** once instance is running

### When Lakebase wins (pay-per-use is cheaper)

- **Very bursty workloads** (<2 hours/day of actual usage)
- **Scale-to-zero advantage** eliminates overnight/weekend cost
- **Agents that need pre-existing data** (branch model avoids ETL)
- **During 50% Azure promotional period** (ends Jan 2027)

### Break-even point (rough estimate)

For a BURST_S instance ($29/month always-on) vs. equivalent Lakebase CU:

```
Snowflake breakeven utilization = $29 / ($0.55 × est_DBU_per_hour)
                                ≈ 29 / (0.55 × 0.75) ≈ 70 hours/month
                                ≈ 2.3 hours/day
```

**If your agents are active > ~2-3 hours/day, Snowflake Postgres is cheaper.**
**If your agents are active < ~2 hours/day, Lakebase may be cheaper (especially with Azure promo).**

---

## Important Caveats

1. **Lakebase DBU consumption rate is opaque** — Databricks does not publish DBU/CU-hour rates in static pricing pages. The estimates above are based on community reports (~$0.55/DBU) and may vary significantly by region and contract.

2. **Snowflake Postgres has no scale-to-zero** — you can SUSPEND an instance (stops billing) but resume takes ~30-60s and resets credentials. The orchestrator pool model keeps instances running to avoid this latency.

3. **Lakebase branch model provides data access** — branches inherit parent data (copy-on-write). Snowflake's empty-database-per-session means agents need separate connections to read source data. This is a functional difference, not just cost.

4. **Snowflake credit prices vary by contract** — Enterprise On Demand is $3/credit, but capacity contracts are typically 10-30% lower. Adjust accordingly.

5. **Lakebase 50% Azure promo expires Jan 2027** — factor this into any near-term comparison.

6. **Storage comparison is asymmetric** — Snowflake Postgres at $30/TB ($0.03/GB) is dramatically cheaper than Lakebase at ~$8.25/GB (15 DBU × $0.55). For storage-heavy workloads, Snowflake wins on storage alone.

---

## Quick Reference: Monthly Cost Table

Assuming Enterprise tier, AWS US East, On Demand pricing:

| Snowflake Instance | $/month (always on) | Equivalent Lakebase (12hr/day active) | Lakebase (24/7 active) |
|---|---|---|---|
| BURST_XS | $14.69 | ~$200–400 | ~$400–800 |
| BURST_S | $29.38 | ~$300–500 | ~$600–1,000 |
| BURST_M | $58.75 | ~$400–700 | ~$800–1,400 |
| STANDARD_L | $153.79 | ~$800–1,200 | ~$1,600–2,400 |
| STANDARD_XL | $307.58 | ~$1,500–2,500 | ~$3,000–5,000 |

*Lakebase ranges reflect uncertainty in DBU consumption rates.*

---

## Sources

- Snowflake Service Consumption Table (effective May 5, 2026)
- Databricks Azure Pricing Page (azure.microsoft.com/en-us/pricing/details/databricks/)
- Databricks Community Forum: "Lakebase Costing: Compute, Storage & Reusable SQL Views"
- Databricks Blog: "Lakebase Autoscaling" (March 2026)
- Reddit r/dataengineering Lakebase pricing discussions
