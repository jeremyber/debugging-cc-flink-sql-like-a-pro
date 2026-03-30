# Debugging Flink SQL on Confluent Cloud Like a Pro
## Workshop Outline & Development Tracker

---

## Workshop Metadata
- **Type**: Hands-on Workshop
- **Duration**: ~4 hours
- **Audience**: Engineers running Flink SQL on Confluent Cloud
- **Status**: 🚧 In Development
- **Last Updated**: 2026-03-27

---

## Learning Objectives

By the end of this workshop, attendees will be able to:
1. Monitor Flink SQL statements using Cloud Console, Query Profiler, and Metrics API
2. Diagnose and resolve common production issues (watermark stalls, state growth, backpressure)
3. Set up effective alerting and error handling for production pipelines
4. Optimize queries for performance and resource efficiency
5. Apply a systematic troubleshooting framework to any Flink SQL issue

---

## Workshop Agenda

| Time  | Block                              | Duration | Type        | Status |
|-------|------------------------------------|----------|-------------|--------|
| 0:00  | Module 0: Fundamentals              | 29 min   | Lecture     | ✅ Outlined |
| 0:29  | Module 1: Monitoring & Observability | 30 min | Lecture+Demo | ✅ Outlined |
| 0:59  | **Lab Block 1**                    | 30 min   | Hands-on    | ✅ Outlined |
| 1:29  | Break                              | 15 min   | -           | - |
| 1:44  | Module 2: Alerting & Error Handling | 35 min | Lecture     | ✅ Outlined |
| 2:19  | **Lab Block 2**                    | 30 min   | Hands-on    | ✅ Outlined |
| 2:49  | Break                              | 10 min   | -           | - |
| 2:59  | Module 3: Query Optimization       | 30 min   | Lecture     | ✅ Outlined |
| 3:29  | **Lab Block 3**                    | 30 min   | Hands-on    | ✅ Outlined |
| 3:59  | Wrap-up & Resources                | 15 min   | Discussion  | ✅ Outlined |

**Total**: 4 hours 14 minutes

---

## Content Development Status

### Legend
- ✅ **Complete** - Content ready for review
- 🚧 **In Progress** - Currently being developed
- 📝 **Outlined** - Structure defined, content needed
- ⏳ **Not Started** - Needs development

---

## Module 0: Fundamentals (29 min)
**Goal**: Level-set core Flink SQL concepts and CCF platform context for effective debugging

### Learning Objectives
- Understand streaming vs batch mental models
- Recognize how Confluent Cloud Flink differs from OSS Flink and other offerings
- Recognize statement lifecycle states and their implications
- Introduce watermarks, state, and changelog modes
- Understand CFU allocation and compute pool behavior

### Content Outline

#### 0.1 Introduction (3 min) - 📝
- Welcome & agenda overview
- Workshop format: lecture → lab → debrief cycle
- Logistics: lab access, support channels

#### 0.2 The Debugging Mindset (2 min) - 📝
- Streaming pipelines as long-running applications
- Where to look first, second, third to find a solution
- The debugging loop: observe → hypothesize → verify → fix

#### 0.3 Streaming vs Batch Mental Model (3 min) - ✅
- **Batch**: Finite data → finite result → query completes
- **Streaming**: Continuous data → continuously updating results → query runs forever
- **Key shift**: Tables are dynamic, queries are applications
- **Implication**: Traditional SQL intuition doesn't always apply

#### 0.4 Confluent Cloud Flink is NOT Just "Managed Flink" (4 min) - 📝
**Critical context**: CCF is the stream processing component of the Confluent Cloud streaming platform

**This is NOT a standalone Flink service**:
- You cannot compare CCF with OSS Flink or other Flink offerings in isolation
- CCF is deeply integrated into the CC ecosystem by design

**Key architectural differences**:

1. **Data sources & sinks**:
   - CCF **only** reads/writes from **Confluent Cloud Kafka**
   - Connecting to other systems (databases, object stores, APIs) → use **Kafka Connectors**
   - ⚠️ **Important terminology**: Say "Kafka Connectors", NOT "connectors" alone
     - Flink has its own connector ecosystem (JDBC, Elasticsearch, etc.)
     - We do NOT support Flink Connectors (except CC Kafka and Faker)
     - People familiar with OSS Flink will assume "Flink Connectors" if you just say "connectors"

2. **Native CC integration**:
   - **Schema Registry**: Topics become tables with schemas automatically
   - **Governance**: Data lineage, tags, and quality metadata flow through
   - **RBAC**: Unified access control across Kafka and Flink

3. **Data lakes**:
   - Reading/writing to transactional data lakes → use **Tableflow**
   - Not handled directly by Flink SQL

**The mental model**:
```
Kafka Connectors → Kafka Topics ⟷ Flink Tables → Kafka Topics → Kafka Connectors
                         ↓ Schema Registry ↓
                      (automatic schema mapping)
```

**Implication for debugging**:
- Source/sink issues? Check Kafka topic health, not Flink connectors
- Schema problems? Look at Schema Registry, not Flink serialization config
- External system integration? Debug Kafka Connectors, not Flink

**Transition**: "Now that you understand CCF's unique position in the platform, let's see what CC manages for you..."

#### 0.5 What Confluent Cloud Manages (3 min) - ✅
- Cluster provisioning & autoscaling
- State backends (RocksDB)
- Checkpointing & fault tolerance
- Upgrades & security patches
- **Focus your debugging on**: Query logic, data quality, configuration

#### 0.6 Statement Lifecycle (4 min) - ✅
| State | Meaning | What to do |
|-------|---------|------------|
| PENDING | Waiting for CFUs | Check compute pool utilization |
| RUNNING | Actively processing | Monitor lag, watermarks, throughput |
| COMPLETED | Finished (DDL/bounded) | Normal for one-time operations |
| FAILED | Unrecoverable error | Check logs, fix root cause |
| DEGRADED | Checkpointing failing | Investigate state growth or resources |
| STOPPED | Manually stopped | Resume or delete |

#### 0.7 Watermarks Fundamentals (5 min) - ✅
- **What**: Mechanism to track event-time progress
- **Why**: Needed to close windows, trigger joins, advance temporal operations
- **Formula**: Watermark = MIN(all partition watermarks)
- **Danger**: One stalled partition → entire pipeline stalls
- **Safety mechanisms**: Idle partition detection, drift alignment
- Preview: We'll debug watermark issues in Lab 1

#### 0.8 State & Changelog Modes (3 min) - ✅
- **Append mode**: Independent events (clickstream, logs)
- **Upsert mode**: Latest value per key (profiles, inventory)
- **State growth**: Every unique key in joins/aggregations consumes state
- **TTL**: Without it, state grows unbounded → DEGRADED
- Preview: We'll fix state explosion in Lab 4

#### 0.9 CFUs Explained (2 min) - ✅
- **CFU** = Confluent Flink Unit (compute resource)
- Autopilot scales CFU per statement automatically
- **Key metrics**: `current_cfus`, `cfu_limit`
- **Warning sign**: `current_cfus = cfu_limit` + PENDING statements = pool exhausted

### Development Notes
- [ ] Create visual diagram for CCF platform architecture (Kafka Connectors → Topics ⟷ Flink Tables)
- [ ] Build simple diagrams for watermark propagation
- [ ] Create visual for statement lifecycle state machine
- [ ] Add concrete examples for append vs upsert modes
- [ ] Add comparison table: CCF vs OSS Flink vs other managed Flink (what to say when customers ask)

---

## Module 1: Monitoring & Observability (30 min)
**Goal**: Master every debugging surface in Confluent Cloud

### Learning Objectives
- Navigate the Statements list to identify unhealthy queries
- Use the Statement Detail panel to diagnose issues
- Interpret Query Profiler metrics (backpressure, busyness, state)
- Read EXPLAIN plans to understand query structure
- Query tables using snapshot mode for state inspection
- Access metrics programmatically via Metrics API

### Content Outline

#### 1.1 The Debugging Toolkit Overview (2 min) - 📝
- Cloud Console (Statements list, Detail panel, Logs)
- Query Profiler (real-time visual monitoring)
- EXPLAIN plans (execution structure)
- Metrics API (programmatic access)
- Snapshot queries (state inspection)

#### 1.2 Statements List - Your Dashboard (4 min) - ✅
**Key columns**:
- **Status**: Current state
- **Messages Behind**: Consumer lag (0 = healthy, growing = problem)
- **Messages In/Out**: Throughput + source/sink watermarks
- **CFU**: Resource consumption
- **Time Created**: How long it's been running

**Pattern recognition**:
- Growing "Messages Behind" → falling behind
- Status = FAILED → check logs immediately
- Status = DEGRADED → state or resource issue
- High CFU with low throughput → inefficiency

#### 1.3 Statement Detail Panel (5 min) - ✅
**Tabs walkthrough**:
- **Overview**: Watermark progression, throughput trends
- **Logs**: Lifecycle events, scaling, errors, UDF output
- **Configuration**: Statement SQL, properties, compute pool

**Charts**:
- Source/sink watermark timelines
- Messages in/out over time
- Consumer lag trends
- CFU usage history

#### 1.4 Query Profiler - Real-Time Visibility (8 min) - ✅
**Visual operator graph** showing data flow

**Per-operator metrics**:
| Metric | What it means | Healthy range | Problem signs |
|--------|---------------|---------------|---------------|
| **Backpressure** | % time slowed by downstream | 0-20% | >50% sustained |
| **Busyness** | % time actively processing | 60-90% | <30% or >95% |
| **State size** | Memory footprint | Stable | Continuously growing |

**Partition view**:
- **Active**: Processing events, advancing watermarks ✅
- **Blocked**: Overwhelmed, delaying watermark calculation ⚠️
- **Idle**: No events, excluded from watermark ℹ️

**New**: **Data skew metrics** showing partition imbalance

#### 1.5 EXPLAIN Statement (5 min) - ✅
See physical execution plan before/after running

**Common operators**:
| Operator | What it does | Has state? | Potential issues |
|----------|--------------|------------|------------------|
| Source | Kafka topic reads | No | - |
| Calc | Filters, projections | No | - |
| GroupAggregate | GROUP BY | Yes ⚠️ | Needs TTL |
| Join | Regular join | Yes (both) ⚠️ | Needs TTL |
| TemporalJoin | FOR SYSTEM_TIME AS OF | Yes (build) | - |
| LookupJoin | External lookup | No | Network latency |
| WindowAggregate | Windowed GROUP BY | Yes (bounded) | - |
| Exchange | Network shuffle | No | Extra if PK mismatch |
| Sink | Kafka writes | No | - |

**Red flags**:
- Unexpected Exchange operators (PK mismatch)
- Stateful operators without TTL
- Multiple redundant scans of same source

#### 1.6 Snapshot Queries for State Inspection (3 min) - ✅
Inspect current table state without continuous query:

```sql
SET 'sql.snapshot.mode' = 'now';
SELECT * FROM my_table WHERE user_id = 'abc123';
```

**Use cases**:
- Verify data actually exists in a table
- Check current state of aggregations
- Debug why joins aren't matching

#### 1.7 Metrics API & External Monitoring (3 min) - ✅
**Key metrics**:
- `io.confluent.flink/pending_records` - Consumer lag
- `io.confluent.flink/compute_pool_utilization/current_cfus`
- `io.confluent.flink/compute_pool_utilization/cfu_limit`
- `io.confluent.flink/current_output_watermark_ms`
- `io.confluent.flink/current_input_watermark_ms`

**Integrations**: Prometheus, Grafana, Datadog, CloudWatch, Azure Monitor

**Transition to demo**: "Let's walk through these tools with a live statement..."

### Guided Demo (included in 30 min) - 🚧
**Script**: 5-minute walkthrough
1. Open Statements list → identify one healthy, one with lag
2. Click detail panel → show watermark chart, logs tab
3. Open Query Profiler → explain backpressure, state view
4. Run EXPLAIN on a simple query → walk through operators
5. Show snapshot query in action

### Development Notes
- [ ] Create annotated screenshots for each tool
- [ ] Record demo video as fallback
- [ ] Build Query Profiler "operator cheat sheet" handout
- [ ] Add note about new skew visualization in Query Profiler

---

## Lab Block 1 (30 min)
**Building on**: Module 0 (watermarks, state) + Module 1 (monitoring tools)

### Lab 1: Watermark Stall Diagnosis (15 min) - ✅
**Scenario**: "Why is my windowed aggregation producing no output?"

**Situation**:
- Tumbling 5-minute window aggregation
- Statement is RUNNING
- Data flowing in (Messages In > 0)
- Zero output (Messages Out = 0)
- No errors in logs

**Skills practiced**:
- Statements list assessment (status, watermarks, throughput)
- Query Profiler partition view (active/blocked/idle)
- Watermark debugging with `CURRENT_WATERMARK()`

**Key concept**: Watermark = MIN(all partitions). One stalled partition blocks everything.

**Expected discovery**: One partition stopped producing data → watermark stuck → windows never close

**Solution path**:
1. Identify partition with stalled watermark in Query Profiler
2. Options to fix:
   - Produce data to that partition
   - Configure `sql.tables.scan.idle-timeout` to exclude idle partitions
   - Use custom watermark strategy

**Debrief questions**:
- What would happen if we didn't have idle partition detection?
- How would this present differently if it were a join instead of a window?

### Lab 2: Watermark Configuration Deep Dive (15 min) - 🚧
**Scenario**: "How do watermark settings affect pipeline behavior?"

**Situation**:
- Multi-source pipeline with different data arrival patterns
- Some sources have bursty data
- Some sources have sparse late-arriving events
- Need to understand tradeoffs between latency and completeness

**Skills practiced**:
- Configuring `sql.tables.scan.idle-timeout`
- Using `sql.tables.scan.watermark-alignment.max-allowed-drift`
- Observing watermark progression changes in Query Profiler
- Measuring impact on output latency

**Key concepts**:
- **Idle timeout**: When to exclude partitions from watermark calculation
- **Drift alignment**: Preventing fast sources from racing ahead
- **Tradeoffs**: Aggressive timeouts = lower latency but more late data

**Exercises**:
1. Baseline: Observe watermark behavior with default settings
2. Experiment: Add `idle-timeout = '15s'` → observe change
3. Experiment: Add `max-allowed-drift = '30s'` → observe change
4. Analysis: Compare output completeness and latency across configurations

**Debrief questions**:
- When would you use aggressive idle timeouts?
- What's the risk of setting drift alignment too low?
- How would you choose these values for a production pipeline?

### Development Notes
- [ ] Build pre-configured environments for each lab
- [ ] Create data generators with controlled partition patterns
- [ ] Add "hints" section for self-paced learners
- [ ] Include comparison table of watermark settings and their effects

---

## Module 2: Alerting & Error Handling (35 min)
**Goal**: Proactive monitoring and graceful failure handling

### Learning Objectives
- Configure Cloud Console notifications for statement issues
- Build effective Prometheus/Grafana dashboards
- Set up appropriate alert rules with thresholds
- Choose the right error-handling mode for each use case
- Query and analyze the DLQ (Dead Letter Queue)

### Content Outline

#### 2.1 The Alerting Philosophy (3 min) - 📝
- **Reactive**: Debugging after failures
- **Proactive**: Catching issues before impact
- **Goal**: Alert on trends, not just failures
- **Anti-pattern**: Alert fatigue from over-monitoring

#### 2.2 Confluent Cloud Notifications (5 min) - ✅
| Notification | Trigger | Severity | What to do |
|--------------|---------|----------|------------|
| Statement failure | → FAILED | Critical | Check logs, fix root cause immediately |
| Statement degraded | → DEGRADED | High | Investigate state/resources within hours |
| Stuck in pending | Long PENDING | Medium | Check compute pool CFU availability |
| Auto-stopped | → STOPPED | Medium | Compute pool deleted, redeploy |
| State size limit | 80% threshold | Medium | Add TTL or optimize query |

**Configuration**: Console → Notifications → Email/Slack/PagerDuty

#### 2.3 Metrics API for Programmatic Monitoring (5 min) - ✅
**Architecture**: Cloud Console → Metrics API → Prometheus/Grafana

**Key metrics to export**:
- Statement health (status enum)
- Consumer lag (`pending_records`)
- CFU utilization (`current_cfus`, `cfu_limit`)
- Watermark progression (`current_input_watermark_ms`, `current_output_watermark_ms`)
- Throughput (`records_in_per_sec`, `records_out_per_sec`)

#### 2.4 Reference Grafana Dashboard (7 min) - ✅
**Panel 1: Statement Health Matrix**
- Grid showing status of all statements
- Color-coded: green (RUNNING), yellow (DEGRADED), red (FAILED)

**Panel 2: Consumer Lag Trends**
- `pending_records` over time per statement
- Alert threshold line at 10-minute sustained increase

**Panel 3: CFU Utilization**
- `current_cfus` vs `cfu_limit` per compute pool
- Alert threshold at 80% sustained

**Panel 4: Watermark Progression**
- Input vs output watermark gap
- Continuously growing gap = falling behind

**Panel 5: Throughput Dashboard**
- Messages in/out per statement
- Identify capacity changes or traffic spikes

#### 2.5 Alert Rule Best Practices (5 min) - ✅
**Per compute pool**:
```
Alert: CFUExhaustion
When: (current_cfus / cfu_limit) > 0.8 for 10 minutes
Severity: Warning
```

**Per statement**:
```
Alert: ConsumerLagGrowing
When: rate(pending_records[10m]) > 0
Severity: Warning
```

```
Alert: StatementFailed
When: statement_status == "FAILED"
Severity: Critical
```

```
Alert: CheckpointFailure
When: statement_status == "DEGRADED"
Severity: High
```

**Threshold philosophy**:
- Use sustained conditions (5-10 min) to avoid flapping
- Alert on trends (rate of change), not just absolute values
- Different thresholds for different business criticality

#### 2.6 Error-Handling Modes Overview (5 min) - ✅
| Mode | Behavior | Visibility | Use when |
|------|----------|------------|----------|
| `fail` | Stop on first error | Full (logs) | Dev/test environments |
| `ignore` | Silently drop bad records | None ⚠️ | Non-critical data, high loss tolerance |
| `log` | Send to DLQ table | Full (queryable) | **Production (recommended)** |

**Default**: `fail` (safe for development)

#### 2.7 Deep Dive: DLQ with `log` Mode (5 min) - ✅
**Configuration**:
```sql
CREATE TABLE orders (
  order_id STRING,
  amount DECIMAL(10,2)
) WITH (
  'error-handling.mode' = 'log'
);
```

**DLQ table**: Automatically created as `orders$errors`

**DLQ schema**:
- `raw_payload` (STRING): Original Kafka message
- `error_reason` (STRING): Why it failed
- `error_timestamp` (TIMESTAMP): When it failed
- Plus all metadata fields

**Query DLQ**:
```sql
SELECT
  error_timestamp,
  error_reason,
  raw_payload
FROM `orders$errors`
ORDER BY error_timestamp DESC
LIMIT 100;
```

**Common error patterns**:
- Deserialization failures (schema mismatch)
- Type conversion errors
- Constraint violations
- Null values in NOT NULL columns

#### 2.8 Choosing the Right Mode (3 min) - ✅
**Decision tree**:
```
Is this production?
├─ No → Use 'fail' (catch problems early)
└─ Yes → Is every single record critical?
    ├─ Yes → Use 'log' (preserve evidence)
    └─ No → Can you tolerate some loss?
        ├─ Yes → Use 'ignore' (with monitoring)
        └─ Not sure → Use 'log' (safe default)
```

**Production recommendation**: Default to `log` mode
- Pipelines stay up during data quality issues
- Full auditability via DLQ
- Can analyze error patterns to fix upstream

#### 2.9 Transition to Labs (2 min) - 📝
- "Now let's practice responding to deserialization errors and state growth..."
- "These are the #1 and #2 production issues you'll face"

### Development Notes
- [ ] Create sample Grafana dashboard JSON for import
- [ ] Build alert rule templates in Prometheus format
- [ ] Create error pattern catalog with real examples
- [ ] Add screenshots of Cloud Console notification config

---

## Lab Block 2 (30 min)
**Building on**: Module 2 (alerting, error handling)

### Lab 3: Deserialization Errors & DLQ (15 min) - ✅
**Scenario**: "Why did my statement fail?"

**Situation**:
- Statement processing IoT sensor readings
- Running smoothly for hours
- Suddenly transitions to FAILED
- Last successful message at 14:23, failure at 14:27

**Skills practiced**:
- Logs tab diagnosis (finding error messages)
- Understanding error-handling modes
- Configuring DLQ with `log` mode
- Querying `$errors` table
- Analyzing error patterns

**Key concept**: Default `fail` mode kills pipeline on first bad record. Production needs `log` mode.

**Expected discovery**: One malformed JSON sensor reading caused failure

**Solution path**:
1. Check Logs tab → find deserialization error
2. Stop statement
3. Alter table to add `WITH ('error-handling.mode' = 'log')`
4. Resume statement
5. Query DLQ to find problematic records
6. Report error pattern to upstream team

**Extensions**:
- Compare behavior between `fail`, `ignore`, and `log` modes
- Write query to aggregate error reasons: `SELECT error_reason, COUNT(*) FROM my_table$errors GROUP BY error_reason`

**Debrief questions**:
- When would you choose `ignore` over `log`?
- How would you monitor DLQ table size in production?
- What's the performance impact of `log` mode?

### Lab 4: State Growth & DEGRADED Status (15 min) - ✅
**Scenario**: "Why is my statement DEGRADED?"

**Situation**:
- Regular JOIN between `transactions` and `customers`
- Running for 2 weeks
- Suddenly transitions to DEGRADED
- Checkpointing failing every 5 minutes
- CFU usage steadily climbing

**Skills practiced**:
- Reading EXPLAIN plans (identifying stateful operators)
- Query Profiler state size analysis
- Interpreting Statement Advisor warnings
- Configuring `sql.state-ttl`
- Converting regular JOIN to temporal JOIN

**Key concept**: Regular JOINs keep both sides in state forever. Without TTL → unbounded growth → DEGRADED.

**Expected discovery**:
- EXPLAIN shows `Join` operator (not `TemporalJoin`)
- Query Profiler shows state growing linearly
- Statement Advisor warning: "Unbounded state detected"

**Solution path** (choose one):
1. **Option A**: Add TTL
   ```sql
   SET 'sql.state-ttl' = '7d';  -- Keep 7 days of data
   ```
2. **Option B**: Convert to temporal join
   ```sql
   -- If you only need current customer data
   SELECT t.*, c.*
   FROM transactions t
   LEFT JOIN customers FOR SYSTEM_TIME AS OF t.$rowtime AS c
     ON t.customer_id = c.id
   ```

**Extensions**:
- Compare EXPLAIN plans before/after conversion
- Monitor state size decrease after applying fix
- Calculate CFU savings

**Debrief questions**:
- When is a regular JOIN actually necessary?
- How do you choose the right TTL value?
- What happens to state during TTL cleanup?

### Development Notes
- [ ] Pre-create environments with both scenarios set up
- [ ] Include "hints" system for self-paced track
- [ ] Create comparison matrices showing before/after metrics
- [ ] Add section on "What would production monitoring look like?"

---

## Module 3: Query Optimization (30 min)
**Goal**: Write efficient queries and manage statement lifecycle

### Learning Objectives
- Use Statement Advisor to catch inefficiencies
- Choose appropriate join types for different scenarios
- Understand primary key alignment and shuffle optimization
- Manage schema evolution safely
- Apply stop/resume workflow correctly

### Content Outline

#### 3.1 The Optimization Mindset (2 min) - 📝
- **Correctness first**: Get it working, then make it efficient
- **Measure, don't guess**: Use Query Profiler, not intuition
- **Optimize for throughput OR latency**, rarely both
- **Prevention > Cure**: Statement Advisor catches issues before deployment

#### 3.2 Statement Advisor - Your Linter (5 min) - ✅
**Built-in checks for**:
- Primary key / upsert key mismatch
- Unbounded state (joins/aggregations without TTL)
- Inefficient patterns (redundant shuffles)
- Missing indexes on temporal join build side

**How to use**:
1. Write query in editor
2. Check Advisor panel (below editor)
3. Address warnings before submitting
4. Warnings persist in Statement detail panel

**Example warning**:
```
⚠️ PRIMARY KEY mismatch detected
Sink table PK: (order_id)
GROUP BY keys: (customer_id, order_date)
Impact: Extra shuffle (Exchange) operator, higher CFU usage
```

#### 3.3 Join Types - Choosing Wisely (8 min) - ✅
|  | Regular JOIN | Temporal JOIN | Lookup JOIN | Interval JOIN |
|--|--------------|---------------|-------------|---------------|
| **State** | Both sides, unbounded | Build side only | None | Both sides, bounded |
| **Use when** | Full history matching | Enriching with latest version | Dimension in external DB | Matches within time window |
| **TTL needed?** | Yes, always ⚠️ | Usually no | N/A | No (bounded by interval) |
| **Latency** | Low | Low | Higher (network call) | Low |
| **Example** | Correlating two event streams | Order enrichment with current customer | Looking up city from zipcode table | Detecting user sessions |

**Decision tree**:
```
Do you need full historical matching?
├─ Yes → Regular JOIN (add TTL!)
└─ No → Do you only need the latest version of right side?
    ├─ Yes → Is it in Kafka?
    │   ├─ Yes → Temporal JOIN (FOR SYSTEM_TIME AS OF)
    │   └─ No → Lookup JOIN (external database)
    └─ No → Are matches within a time window?
        └─ Yes → Interval JOIN
```

**Common mistake**: Using regular JOIN when temporal would work
- **Problem**: 10x higher state, higher CFU, DEGRADED risk
- **Fix**: Convert to `FOR SYSTEM_TIME AS OF`

#### 3.4 Primary Key Alignment (5 min) - ✅
**The rule**: Sink PRIMARY KEY should match GROUP BY keys

**Why it matters**:
- Misaligned keys → extra Exchange (shuffle) operator
- Shuffling redistributes data across tasks → network overhead
- Can double CFU usage for high-throughput queries

**Example - WRONG**:
```sql
CREATE TABLE orders_by_customer (
  customer_id STRING,
  order_count BIGINT,
  PRIMARY KEY (customer_id)  -- Matches GROUP BY ✅
);

-- But inserting from...
INSERT INTO orders_by_customer
SELECT
  customer_id,
  COUNT(*) as order_count
FROM orders
GROUP BY customer_id, region;  -- GROUP BY includes 'region' ⚠️
```

**EXPLAIN shows**:
```
GroupAggregate(groupBy=[customer_id, region])
  └─ Exchange(distribution=[hash[customer_id, region]])  ⚠️ Extra shuffle
       └─ Exchange(distribution=[hash[customer_id]])      ⚠️ Another shuffle
            └─ Sink
```

**Fixed**:
```sql
-- Option 1: Add region to PK
PRIMARY KEY (customer_id, region)

-- Option 2: Remove region from GROUP BY
GROUP BY customer_id
```

#### 3.5 Statement Sets for Efficiency (3 min) - ✅
**Problem**: Multiple queries reading same source → multiple scans

**Example - INEFFICIENT**:
```sql
-- Query 1: Count by region
INSERT INTO orders_by_region
SELECT region, COUNT(*) FROM orders GROUP BY region;

-- Query 2: Count by customer
INSERT INTO orders_by_customer
SELECT customer_id, COUNT(*) FROM orders GROUP BY customer_id;
```
This scans `orders` **twice**.

**Solution**: EXECUTE STATEMENT SET
```sql
EXECUTE STATEMENT SET
BEGIN
  INSERT INTO orders_by_region
  SELECT region, COUNT(*) FROM orders GROUP BY region;

  INSERT INTO orders_by_customer
  SELECT customer_id, COUNT(*) FROM orders GROUP BY customer_id;
END;
```
This scans `orders` **once**, shares the source.

**CFU savings**: Can be 30-50% when consolidating multiple similar queries

#### 3.6 Schema Evolution & Running Statements (5 min) - ✅
**Critical fact**: Running statements snapshot schemas at submission

**What this means**:
- `ALTER TABLE ADD COLUMN` won't be picked up automatically
- Existing statements continue with old schema
- New columns appear as NULL or cause deserialization errors

**Safe workflow**:
1. **Stop** the statement
2. Apply schema changes (`ALTER TABLE ...`)
3. **Resume** the statement (picks up from checkpoint with new schema)

**Alternative - error handling safety net**:
- Configure `'error-handling.mode' = 'log'`
- Allows pipeline to survive unexpected schema changes
- DLQ captures mismatched records
- Gives you time to stop/fix/resume properly

**Anti-pattern**:
❌ Applying schema changes while statement is running, hoping it works

**Production pattern**:
✅ Coordinate schema changes with statement restarts during maintenance window

#### 3.7 Statement Management Operations (2 min) - ✅
| Action | What it does | State preserved? | Use when |
|--------|--------------|------------------|----------|
| **Stop** | Gracefully halts processing | Yes (checkpointed) | Maintenance, schema changes, config updates |
| **Resume** | Picks up from last checkpoint | Yes | After fixing issues |
| **Delete** | Removes statement and all state | No (irreversible) ⚠️ | Permanently retiring a pipeline |

**Stop is safe**: State is checkpointed, can resume later
**Delete is permanent**: State is gone, cannot undo

### Development Notes
- [ ] Create visual decision trees for join type selection
- [ ] Build EXPLAIN plan comparison tool/worksheet
- [ ] Add CFU cost calculator for different patterns
- [ ] Include schema evolution timeline diagram

---

## Lab Block 3 (30 min)
**Building on**: Module 3 (optimization, lifecycle management)

### Lab 5: Primary Key Mismatch & Shuffle Optimization (15 min) - ✅
**Scenario**: "Why is my statement using so many CFUs?"

**Situation**:
- GROUP BY aggregation on `orders` table
- Grouping by `customer_id` and `order_date`
- Sink table has PRIMARY KEY on just `customer_id`
- CFU usage is 2x higher than expected
- Statement Advisor showing warning (but ignored)

**Skills practiced**:
- Reading EXPLAIN plans to spot Exchange operators
- Counting shuffle operations
- Understanding PK alignment rules
- Measuring CFU impact of optimizations
- Using Statement Advisor proactively

**Key concept**: Sink PRIMARY KEY must match GROUP BY keys to avoid extra shuffles

**Expected discovery**:
- EXPLAIN shows two Exchange operators (double shuffle)
- Query Profiler shows high network I/O
- Statement Advisor warned about PK mismatch

**Solution path**:
1. Run EXPLAIN on current query → count Exchange nodes
2. Fix PRIMARY KEY to include both `customer_id` and `order_date`
3. Resubmit statement
4. Run EXPLAIN again → verify one fewer Exchange
5. Monitor CFU reduction in Statement detail panel

**Metrics to compare**:
- Before: X CFUs, Y Exchange operators
- After: X/2 CFUs, Y-1 Exchange operators

**Extension exercise**:
- What if you need the PK to be just `customer_id` for downstream consumers?
- Explore using a view or separate materialization

**Debrief questions**:
- When is an Exchange operator legitimate vs wasteful?
- How do you balance PK design for performance vs downstream needs?
- What's the CFU cost per shuffle operation?

### Lab 6: Schema Evolution & Stop/Resume Workflow (15 min) - ✅
**Scenario**: "Why is my statement failing after a schema change?"

**Situation**:
- Statement enriching orders with customer data
- Upstream team added new column `customer_tier` to customers table
- Statement started seeing deserialization errors
- Some records have the field, some don't
- Need to safely incorporate new column

**Skills practiced**:
- Understanding schema snapshot behavior
- Executing stop/alter/resume workflow
- Using error-handling as safety net
- Verifying schema changes propagate correctly
- Testing with snapshot queries

**Key concept**: Running statements don't auto-pick up schema changes. Must stop/resume.

**Expected discovery**:
- Statement is using old schema (no `customer_tier`)
- New data includes field → deserialization fails
- SHOW CREATE TABLE shows new column, but statement doesn't see it

**Solution path**:
1. Observe errors in Logs tab
2. Stop the statement (preserves checkpoint)
3. Run SHOW CREATE TABLE to confirm new schema
4. Resume the statement
5. Verify with snapshot query that new column appears
6. Check Logs for successful restart

**Alternative approach** (demonstrate):
- Configure `'error-handling.mode' = 'log'` BEFORE stopping
- Resume → bad records go to DLQ instead of failing
- Gives time to coordinate schema updates

**Extension exercise**:
- What happens if you add a NOT NULL column without default?
- How would you handle removing a column?

**Debrief questions**:
- When would you use error-handling vs stop/resume?
- How do you coordinate schema changes across team boundaries?
- What's the difference between DDL evolution and statement schema updates?

### Development Notes
- [ ] Create lab environments with pre-configured mismatches
- [ ] Build "before/after" comparison worksheets
- [ ] Include EXPLAIN plan reading guide
- [ ] Add troubleshooting flowchart for schema issues

---

## Wrap-up & Resources (15 min)

### 4.1 Troubleshooting Decision Tree (5 min) - ✅
**Visual flowchart** (to be designed):

| Symptom | Check | Action |
|---------|-------|--------|
| **FAILED** | Logs: Deserialization error? | Fix data OR set `error-handling.mode = 'log'` |
| | Logs: Query logic error? | Fix query, resubmit |
| | Logs: Permission error? | Check RBAC roles, service account |
| | Logs: Missing topic? | Create topic or fix table reference |
| **DEGRADED** | Query Profiler: State growing? | Add TTL or change join type |
| | Statement Advisor: PK mismatch? | Fix PRIMARY KEY alignment |
| | Metrics: CFU maxed? | Optimize query OR increase pool |
| | None of above? | Contact support (likely internal issue) |
| **RUNNING, no output** | Query Profiler: Idle partitions? | Check partition view |
| | Watermark: Advancing? | `SELECT CURRENT_WATERMARK($rowtime)` |
| | Watermark: Stuck? | Configure `idle-timeout`, custom watermark, or produce data |
| **RUNNING, falling behind** | Query Profiler: Backpressure? | Find bottleneck operator |
| | Query Profiler: State growing? | Add TTL or change join type |
| | Metrics: Data skew? | Check partition distribution |
| | None of above? | Increase CFU limit |

### 4.2 Quick Reference Card (5 min) - ✅
**Distributed as handout/PDF**

| Problem | Tool / Command |
|---------|----------------|
| Inspect table definition | `SHOW CREATE TABLE t` |
| Check execution plan | `EXPLAIN <query>` |
| Debug watermarks | `SELECT CURRENT_WATERMARK($rowtime) FROM t` |
| Check per-partition data | `SELECT $partition, MAX($rowtime) FROM t GROUP BY $partition` |
| Inspect current state | `SET 'sql.snapshot.mode' = 'now'; SELECT ...` |
| Set state TTL | `SET 'sql.state-ttl' = '1h'` |
| Enable DLQ | `WITH ('error-handling.mode' = 'log')` |
| Configure idle timeout | `SET 'sql.tables.scan.idle-timeout' = '15s'` |
| Align watermark drift | `SET 'sql.tables.scan.watermark-alignment.max-allowed-drift' = '30s'` |
| Name statements | `SET 'client.statement-name' = 'my-pipeline-v1'` |
| Query DLQ | `SELECT * FROM my_table$errors` |

### 4.3 Resources & Documentation (3 min) - 📝
**Confluent Cloud Flink Specific**:
- [CCF Architecture & Integration](https://docs.confluent.io/cloud/current/flink/overview.html) - Platform positioning
- [Kafka Connectors vs Flink Connectors](https://docs.confluent.io/cloud/current/connectors/index.html) - When to use what
- [Tableflow for Data Lakes](https://docs.confluent.io/cloud/current/tableflow/index.html) - Iceberg integration

**Debugging & Operations**:
- [Monitor and Manage Statements](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/monitor.html)
- [Query Profiler Guide](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/query-profiler.html)
- [Resolve Statement Issues](https://docs.confluent.io/cloud/current/flink/troubleshoot/index.html)
- [Production Best Practices](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/best-practices.html)
- [Watermark Debugging Examples](https://docs.confluent.io/cloud/current/flink/reference/queries/watermarks.html)

**Background on Flink (for core concepts)**:
- Apache Flink Documentation (concepts like state, watermarks, windows)
- ⚠️ Note: Implementation details differ significantly in CCF - use Confluent docs for how-to guides

**Community**:
- Confluent Community Slack
- Stack Overflow: [apache-flink] tag
- Confluent Community Forum

### 4.4 What's Next? (2 min) - 📝
**Suggested learning paths**:
- Advanced Flink SQL patterns (multi-way joins, complex CEP, match_recognize)
- Custom UDFs and UDAFs for business logic
- Integration with external systems via **Kafka Connectors** (not Flink connectors)
- Data lake integration via **Tableflow**
- CI/CD for Flink SQL pipelines (GitOps, statement versioning)

**Workshop feedback**:
- Survey link
- Office hours schedule
- Slack channel for questions

### 4.5 Q&A (remaining time) - 📝

### Development Notes
- [ ] Design visual decision tree (Mermaid diagram or similar)
- [ ] Create printable quick reference card (PDF, 1 page)
- [ ] Compile resource list with clickable links
- [ ] Set up post-workshop support channel

---

## Lab Infrastructure Requirements

### Per-Attendee Environment
- [ ] Confluent Cloud organization with Flink enabled
- [ ] Compute pool (2-5 CFUs pre-allocated)
- [ ] Pre-created Kafka topics for each lab
- [ ] Sample data generators (dockerized)
- [ ] Access to Cloud Console
- [ ] Optional: CLI access for advanced users

### Data Generators Needed
- [ ] **Lab 1**: Multi-partition topic with one partition that stops
- [ ] **Lab 2**: Multi-source topics with different arrival patterns
- [ ] **Lab 3**: Valid + malformed JSON sensor readings
- [ ] **Lab 4**: High-cardinality transaction + customer streams
- [ ] **Lab 5**: Orders data with known GROUP BY pattern
- [ ] **Lab 6**: Customers table with schema evolution trigger

### Monitoring Setup
- [ ] Shared Grafana instance (read-only for attendees)
- [ ] Pre-configured dashboards for reference
- [ ] Metrics API credentials (per attendee or shared?)

---

## Content Development Checklist

### Module Content
- [ ] Module 0: Create CCF platform architecture diagram (Kafka Connectors → Topics ⟷ Flink)
- [ ] Module 0: Build CCF vs OSS Flink comparison table (for FAQ / appendix)
- [ ] Module 0: Build diagrams for watermarks and state
- [ ] Module 1: Screenshot all Cloud Console surfaces
- [ ] Module 1: Record guided demo video
- [ ] Module 2: Create Grafana dashboard JSON template
- [ ] Module 2: Build alert rule examples (Prometheus format)
- [ ] Module 3: Design join type decision tree visual
- [ ] Wrap-up: Design troubleshooting decision tree
- [ ] Wrap-up: Create printable quick reference card

### Lab Development
- [ ] Lab 1: Build watermark stall scenario + data generator
- [ ] Lab 2: Build watermark configuration scenarios
- [ ] Lab 3: Build deserialization error scenario + malformed data
- [ ] Lab 4: Build state growth scenario + high-cardinality data
- [ ] Lab 5: Build PK mismatch scenario + sample queries
- [ ] Lab 6: Build schema evolution scenario + migration script
- [ ] All labs: Write solution guides
- [ ] All labs: Create "hints" system for self-paced track
- [ ] All labs: Build verification scripts (auto-check if solved correctly)

### Infrastructure
- [ ] Provision Confluent Cloud test org
- [ ] Set up compute pools (dev, staging for testing)
- [ ] Build Docker images for data generators
- [ ] Deploy Grafana instance
- [ ] Configure Metrics API integrations
- [ ] Write infrastructure-as-code (Terraform?)
- [ ] Create attendee onboarding script

### Materials
- [ ] Slide deck (all modules)
- [ ] Lab worksheets (printable PDFs)
- [ ] Quick reference card
- [ ] Troubleshooting decision tree poster
- [ ] Pre/post workshop surveys
- [ ] Certificate of completion template

---

## Delivery Notes

### Facilitation Tips
- **Pacing**: Modules are lecture-heavy, labs are hands-on. Balance talk vs work time.
- **Breaks**: Hard stop at 1:25 and 2:45. Attendees will need brain breaks.
- **Lab support**: Have TAs/colleagues ready to help during lab blocks
- **Async option**: Some may work faster/slower. Have "stretch goals" for fast finishers.

### Presentation Style
- **Live demos**: Real Cloud Console, not slides whenever possible
- **War stories**: Share real production debugging anecdotes
- **Interactive polls**: "Who has seen DEGRADED status?" to gauge experience
- **Avoid**: Reading slides verbatim, going too deep into Flink internals

### Accessibility
- [ ] Ensure all slides have sufficient color contrast
- [ ] Provide alt text for all diagrams
- [ ] Make lab instructions available as plain text (not just in UI)
- [ ] Record session for async viewing

---

## Success Metrics

### Learning Outcomes (measure via post-workshop survey)
- Can identify statement health from Statements list: **>90%**
- Can use Query Profiler to diagnose backpressure: **>80%**
- Can configure error-handling modes: **>85%**
- Can explain when to use temporal vs regular JOIN: **>75%**
- Feel confident debugging production Flink issues: **>70%**

### Engagement Metrics
- Lab completion rate: **>80%** complete at least 4/6 labs
- Question activity during Q&A: **>50%** ask at least one question
- Post-workshop Slack channel activity: Sustained for 2+ weeks

### Business Impact (measure 30 days post-workshop)
- Reduction in support tickets related to Flink: **>30%**
- Faster time-to-resolution for Flink incidents: **>20% improvement**
- Increase in Flink adoption (new statements created): **>15%**

---

## Version History
- **v0.1** (2026-03-27): Initial outline created from workshop notes
- **v0.2** (TBD): Incorporate feedback on watermark labs and skew metrics

---

## Contributors & Reviewers
- **Author**: Jeremy (initial design)
- **Feedback**: Colleague feedback on skew metrics and watermark config labs
- **Reviewers needed**:
  - [ ] Flink product team (technical accuracy)
  - [ ] Field engineering (real-world scenarios)
  - [ ] Learning & development (instructional design)

---

## Open Questions / Decisions Needed
1. **Lab environment**: Self-service Confluent Cloud orgs vs shared org with namespacing?
2. **Data generators**: Dockerized local vs cloud-hosted?
3. **Grafana**: Shared read-only vs per-attendee instances?
4. **Workshop format**: In-person, virtual, or hybrid?
5. **Certification**: Offer completion certificate? Requires what criteria?
6. **Pricing**: Internal only, or external offering? If external, what price point?
7. **Prerequisites**: Should attendees complete Flink SQL fundamentals course first?
8. **OSS Flink users**: Should we include a dedicated "Common misconceptions when coming from OSS Flink" section or Q&A panel? How do we handle "Why can't I use Flink connector X?" questions?

---

**END OF OUTLINE**
