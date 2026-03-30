# Debugging Flink SQL on Confluent Cloud Like a Pro

A hands-on workshop teaching engineers how to monitor, debug, and optimize Flink SQL statements running on Confluent Cloud. This repository contains lecture modules and practical lab exercises for diagnosing and resolving real-world production issues.

## Prerequisites

- Access to a Confluent Cloud environment with Flink enabled
- Basic understanding of SQL and streaming concepts
- Familiarity with the Confluent Cloud Console

## Workshop Structure

The workshop is organized into lecture modules followed by hands-on lab exercises. Total duration: approximately 4 hours.

### Modules

| Module | Topic | Duration |
|--------|-------|----------|
| Module 0 | Fundamentals | 29 min |
| Module 1 | Monitoring & Observability | 30 min |
| Module 2 | Alerting & Error Handling | 35 min |
| Module 3 | Query Optimization | 30 min |

### Labs

| Lab | Topic | Description |
|-----|-------|-------------|
| Lab 1 | Watermark Stall | Debugging why windowed aggregations produce no output due to stalled watermarks |
| Lab 2 | Watermark Configuration | Understanding idle timeouts and drift alignment for multi-source pipelines |
| Lab 3 | Deserialization Errors & DLQ | Handling malformed data with error-handling modes and Dead Letter Queues |
| Lab 4 | State Growth & DEGRADED Status | Diagnosing unbounded state growth in joins and applying TTL or temporal joins |
| Lab 5 | Primary Key Mismatch | Optimizing queries by aligning PRIMARY KEYs with GROUP BY keys to eliminate shuffles |
| Lab 6 | Schema Evolution | Safely managing schema changes with the stop/resume workflow |

## Learning Objectives

By the end of this workshop, you will be able to:

1. Monitor Flink SQL statements using Cloud Console, Query Profiler, and Metrics API
2. Diagnose and resolve common production issues (watermark stalls, state growth, backpressure)
3. Set up effective alerting and error handling for production pipelines
4. Optimize queries for performance and resource efficiency
5. Apply a systematic troubleshooting framework to any Flink SQL issue

## Workshop Status

This workshop is currently in development. Content is being added incrementally to modules and labs.

## Key Concepts Covered

- Statement lifecycle states and their implications
- Watermark fundamentals and debugging techniques
- State management and TTL configuration
- Error-handling modes (fail, ignore, log)
- Join type selection (regular, temporal, lookup, interval)
- Primary key alignment and shuffle optimization
- Query Profiler metrics (backpressure, busyness, state size)
- Cloud Console monitoring and alerting
