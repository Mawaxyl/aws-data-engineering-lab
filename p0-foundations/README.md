# P0 — Foundations: identity, access and networking

> Part of the **CityMove Analytics** AWS data engineering lab.
> **Status:** ✅ Complete · **Services:** IAM, IAM Identity Center, VPC, AWS Budgets

---

## 1. Business problem

CityMove needs a safe place to build its data platform. Before any data arrives, access must
be controlled, costs must be watched, and databases must not be reachable from the internet.

## 2. Architecture

```mermaid
flowchart TB
  user[Engineer] -->|SSO, short-lived credentials| idc[IAM Identity Center]
  net[Internet] <--> igw[Internet Gateway]
  subgraph vpc[VPC 10.0.0.0/16, eu-west-1]
    igw <--> pub[2 public subnets<br/>eu-west-1a and 1b]
    priv[2 private subnets<br/>eu-west-1a and 1b]
    priv --> gw[Gateway endpoints]
  end
  gw --> s3[(Amazon S3)]
  gw --> ddb[(DynamoDB)]
```

| Choice | Why, and not the alternative |
| --- | --- |
| IAM Identity Center | Credentials expire, so there are no long-lived access keys to leak |
| Two Availability Zones | One zone failing does not take everything down |
| Gateway endpoints for S3 and DynamoDB | Free. A NAT Gateway would cost about $33 a month |
| Security groups that refer to each other | Access follows the role of a resource, not its IP address |

## 3. What was built

| Part | Detail |
| --- | --- |
| Everyday login | `DataEngineer` permission set (PowerUserAccess, 4 hours) |
| Admin login | `AdminAccess` permission set (1 hour), used only when needed |
| Public subnets | `10.0.1.0/24`, `10.0.2.0/24`, with a route to the Internet Gateway |
| Private subnets | `10.0.11.0/24`, `10.0.12.0/24`, with no route to the internet |
| Cost alerts | $2 a day, $30 a month, and anomaly detection |

**Security groups**

| Group | Allows in | Why |
| --- | --- | --- |
| Glue | All TCP from itself | Glue workers must talk to each other |
| Database | Port 5432 from the Glue group only | Only Glue jobs can reach PostgreSQL |
| Kafka client | Port 9098 from itself | Kafka access using IAM (Project 3) |

## 4. How it was built

1. Created the VPC in the console to learn what each option does.
2. Deleted it and rebuilt it from [`01-create-vpc.sh`](../scripts/01-create-vpc.sh).
3. Checked it with [`02-verify.sh`](../scripts/02-verify.sh): **22 passed, 1 warning, 0 failed**.

The IDs that later projects use are in [`infra/vpc-outputs.json`](./infra/vpc-outputs.json).

## 5. Screenshots

**Public subnets**

![Public VPC setup](./screenshots/public_vpc.png)

**Private subnets**

![Private VPC setup](./screenshots/private_vpc1a.png)

## 6. Security review

| Question | Answer |
| --- | --- |
| Who can get in? | Only Identity Center users, with MFA. There are no IAM users |
| Are there long-lived keys? | No. `~/.aws/credentials` does not exist |
| Can the internet reach the private subnets? | No. They have no route to the Internet Gateway |

## 7. Cost

**$0 a month.** The VPC, subnets, route tables, security groups and gateway endpoints are free.
It stays in place because later projects use it.

## 8. What I learned

- A subnet is public only because its route table sends `0.0.0.0/0` to an Internet Gateway.
- "Service not supported" can be a policy, not a technical limit. My first AWS account had
  organisation rules that blocked services I needed.
- Check the "Last updated" time in the console before deciding something is broken.

Errors and causes: [`NOTES.md`](./NOTES.md) · Background: [networking primer](../docs/networking-primer.md)
