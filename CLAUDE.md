# Debugging Flink SQL on Confluent Cloud Like a Pro - Workshop

## Project Overview

This repository contains all materials for a 4-hour hands-on workshop teaching engineers how to debug, monitor, and optimize Flink SQL statements on Confluent Cloud.

**Target Audience**: Engineers running Flink SQL on Confluent Cloud
**Format**: Lecture + hands-on labs with real scenarios
**Duration**: ~4 hours

## Repository Structure

```
debugging-cc-flink-sql-like-a-pro/
├── README.md                           # Workshop overview and getting started
├── CLAUDE.md                           # This file - project structure and conventions
├── flink-debugging-workshop-outline.md # Detailed workshop outline and development tracker
│
├── modules/                            # Lecture content for each module
│   ├── module-0-fundamentals/
│   │   ├── README.md                   # Module overview and content
│   │   └── img/                        # Images and diagrams for this module
│   ├── module-1-monitoring/
│   │   ├── README.md
│   │   └── img/
│   ├── module-2-alerting/
│   │   ├── README.md
│   │   └── img/
│   └── module-3-optimization/
│       ├── README.md
│       └── img/
│
├── labs/                               # Hands-on lab exercises
│   ├── lab-1-watermark-stall/
│   │   ├── README.md                   # Lab instructions and exercises
│   │   └── img/                        # Screenshots and diagrams
│   ├── lab-2-watermark-config/
│   │   ├── README.md
│   │   └── img/
│   ├── lab-3-deserialization-errors/
│   │   ├── README.md
│   │   └── img/
│   ├── lab-4-state-growth/
│   │   ├── README.md
│   │   └── img/
│   ├── lab-5-primary-key-mismatch/
│   │   ├── README.md
│   │   └── img/
│   └── lab-6-schema-evolution/
│       ├── README.md
│       └── img/
│
└── assets/                             # Shared resources
    ├── diagrams/                       # CCF architecture, watermark flows, etc.
    └── logos/                          # Confluent branding
```

**Note**: This is a preliminary structure. Additional folders (data-generators, infrastructure, reference materials, etc.) can be added as the workshop develops.

## Development Guidelines

### Code Style

- **SQL**: Use uppercase for keywords, lowercase for identifiers
- **Python** (data generators): Follow PEP 8
- **Shell scripts**: Use shellcheck, include error handling with `set -euo pipefail`
- **Markdown**: Use consistent heading levels, include table of contents for long docs

### File Naming

- Use kebab-case for directories: `lab-1-watermark-stall/`
- Use kebab-case for files: `quick-reference-card.md`
- SQL files: descriptive names like `setup.sql`, `solution.sql`
- Diagrams: Include context like `ccf-platform-architecture.png`

### SQL Conventions

- Always include comments explaining the "why" not just the "what"
- Use explicit table aliases in joins for clarity
- Include error-handling mode in production examples: `'error-handling.mode' = 'log'`
- Show both the problem and solution in lab materials

### Lab Structure

Each lab should include:
1. **Scenario**: Real-world problem description
2. **Skills practiced**: Specific tools/concepts covered
3. **Expected discovery**: What attendees should find
4. **Solution path**: Step-by-step resolution
5. **Debrief questions**: Reinforce learning

### Documentation Standards

- Every directory should have a README.md explaining its purpose
- Include examples wherever possible
- Link to official Confluent docs for deep dives
- Call out CCF-specific differences from OSS Flink
- Use img/ folders within each module/lab for images and diagrams

## Key Project Principles

### Confluent Cloud Flink Context

**Critical**: This workshop is about **Confluent Cloud Flink**, not generic Apache Flink.

- Always use "Confluent Cloud Flink" or "CCF" in materials
- Distinguish "Kafka Connectors" (CC ecosystem) from "Flink Connectors" (OSS ecosystem)
- Emphasize platform integration: Schema Registry, RBAC, Tableflow
- Link to `docs.confluent.io` not generic Flink docs for how-tos

### Hands-On First

- Minimize lecture time, maximize lab time
- Every concept should be practiced in a lab
- Use real Cloud Console, not just slides
- Share war stories from production debugging

### Production-Ready Patterns

- Teach defensive practices: error-handling modes, state TTL, monitoring
- Avoid toy examples - use realistic scenarios
- Show what works at scale, not just what works in demos

## Tools & Technologies

### Required

- **Confluent Cloud**: Flink, Kafka, Schema Registry
- **Git**: Version control
- **Markdown**: Documentation

### To be added later

- Docker (data generators)
- Terraform (infrastructure)
- Grafana/Prometheus (monitoring examples)

## Git Workflow

- **Main branch**: Stable, tested workshop content
- **Feature branches**: Use `feature/lab-X-name` or `feature/module-Y-topic`
- **Commits**: Use conventional commit format
  - `feat: add lab 3 deserialization exercise`
  - `docs: update quick reference with new metrics`
  - `fix: correct watermark query in lab 1`

## Release Process

- Tag stable versions: `v1.0.0`, `v1.1.0`
- Use semantic versioning
- Create release notes highlighting changes
- Maintain a CHANGELOG.md

## Development Status

This is a preliminary workshop in development. Content will be added incrementally:
- Module content in markdown format
- Lab exercises with instructions and solutions
- Images and diagrams as needed
- Additional infrastructure and tooling as the workshop matures

## Contributing

When adding new content:

1. Add module content to appropriate module-X-name/ folder
2. Add lab exercises to labs/lab-X-name/ folder
3. Place images in img/ subfolder within each module/lab
4. Update flink-debugging-workshop-outline.md to track progress
5. Keep README.md current with workshop overview
