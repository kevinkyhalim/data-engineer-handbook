# Week 5 Data Pipeline Maintenance - Homework Answers

# 1. Primary and Secondary Owners of the Pipelines 

## Primary Owners
Person 1: Unit-level profit & Daily growth needed for experiments
Person 2: Aggregate profit reported to investors
Person 3: Aggregate growth reported to investors
Person 4: Aggregate engagement reported to investors

## Secondary Owners
Person 1: Aggregate engagement reported to investors
Person 2: Unit-level profit & Daily growth needed for experiments
Person 3: Aggregate profit reported to investors
Person 4: Aggregate growth reported to investors

# 2. On-call schedule
Every month, each person will be on call on different weeks, and every end of month each person can indicate if they would like to have specific weeks during the next month (or in future months) in case they are planning for holidays.

Each pipeline should have a run book, filled with common issues and troubleshooting methods and SLAs so those on call can understand what is required of them.

# 3. Creating Runbooks for all the pipelines related to investors

**Run book for Aggregate Profit for Investors**

Primary Owner: Person 2
Secondary Owner: Person 3

- Common Issues:
	- Aggregation Errors: Incorrect grouping logic, double-counting across segments
	- Reconciliation Failures: Mismatches with financial systems, audit trail gaps
	- Regulatory Compliance: Missing required fields, formatting violations
	- Historical Data: Backfill failures, inconsistent historical calculations
	- Performance Bottlenecks: Slow aggregation across large datasets
	- Data Lineage: Inability to trace profit components back to source

- Upstream Pipeline
	- Profit Pipeline
- Downstream Pipeline
	- Dashboards for profit
	
SLAs
Data should land 4 hours after UTC midnight; OR
6 hours after UTC if neither the primary or secondary owner is on call


**Run book for Aggregate Growth for Investors**

Primary Owner: Person 3
Secondary Owner: Person 4

-Common Issues:
	- Metric Definitions: Inconsistent growth calculations, period-over-period errors
	- User Deduplication: Cross-platform user counting, identity resolution failures
	- Retention Calculations: Incorrect cohort analysis, churn definition problems
	- Benchmark Comparisons: External data integration issues, industry standard misalignment
	- Forecast Accuracy: Model drift, assumption validation failures
	- Stakeholder Alignment: Conflicting metric interpretations, reporting discrepancies

- Upstream Pipeline
	- Growth pipeline
- Downstream Pipeline
	- Dashboards for growth

SLAs
Data should land 4 hours after UTC midnight; OR
6 hours after UTC if neither the primary or secondary owner is on call


**Run book for Aggregate Engagement for Investors**

Primary Owner: Person 4
Secondary Owner: Person 1

- Common Issues:
	- Engagement Definition: Inconsistent activity thresholds, multi-platform aggregation
	- User Segmentation: Incorrect user categorization, lifecycle stage misalignment
	- Seasonal Adjustments: Holiday patterns, business cycle impacts not accounted for
	- Platform Integration: Cross-platform engagement tracking, API rate limiting
	- Data Sampling: Incomplete user activity data, biased sampling methods
	- Metric Staleness: Delays in engagement score calculations, batch processing issues- 

- Upstream Pipeline
	- Engagement Pipeline
- Downstream Pipeline
	- Dashboards for engagement

SLAs
Data should land 4 hours after UTC midnight; OR
6 hours after UTC if neither the primary or secondary owner is on call