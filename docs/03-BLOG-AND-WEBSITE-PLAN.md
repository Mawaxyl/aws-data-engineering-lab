# Blog Series & Portfolio Website Plan

---

## Part A — The blog

### A.1 Where to publish

Publish to **your own site first**, then syndicate. Owning the canonical URL is what builds your domain over time; the platforms are distribution.

| Platform | Why | Notes |
|---|---|---|
| **Your own site** (see Part B) | You own it, it's the portfolio | Canonical URL always |
| **dev.to** | Big dev audience, free, good SEO | Set `canonical_url` in front matter |
| **Medium** (Towards Data Engineering, Towards AWS) | Reach + publication distribution | Use the "Import story" tool so canonical points home |
| **Hashnode** | Can map to your own domain, dev-focused | Also supports canonical |
| **LinkedIn** | Where recruiters actually are | Post a 200-word summary + diagram + link. **Not** the full article |

Rhythm: publish one post per week while you build. Don't wait until everything is finished — you won't do it, and a series that appears weekly gets far more traction than 12 posts dumped at once.

### A.2 The post template

Reuse this structure for every post. It's built around one rule: **lead with the finding or the problem, never with the architecture.**

```markdown
# [Outcome-focused title — a result or a problem, not "Building X with Y"]

*[One-sentence hook: the surprising finding or the concrete pain.]*

**Series:** AWS Data Engineering, post N of 12 · **Code:** [GitHub](...) · **Reading time:** ~8 min

## The problem
[3–4 sentences of business context. What question couldn't be answered, and
what was the cost of that? No AWS service names yet.]

## The architecture
![architecture](./diagram.png)
[Short paragraph. Then a table: service → why this one and not the alternative.
The "and not the alternative" is the part readers value.]

## Building it
[3–5 subsections. Real code, not pseudocode. Show the config that matters and
say why. Skip boilerplate — link to the repo for that.]

## What broke
[**The most valuable section in the post.** A real error message, the wrong
theory you had, and the actual cause. This is what makes a post credible and
what makes it rank in search, because someone else is googling that exact error.]

## The result
[Numbers. Query time before/after. Data scanned before/after. Cost.
Screenshot of the dashboard or the Step Functions graph.]

## What I'd do differently
[2–3 honest points. Shows judgment, not just execution.]

## What this maps to on the DEA-C01 exam
[2–3 bullets. This is what makes the series useful to other people
studying, and it's a big share of your traffic.]

---
*Next: [title of the next post]*
```

**Two rules that matter more than the template:**

1. **Every post needs a diagram and at least one screenshot with real numbers.** Posts without images don't get read. Posts with a "before: 4.2s / 890 MB scanned → after: 0.3s / 12 MB scanned" table get shared.
2. **The "What broke" section is your differentiator.** Ninety percent of AWS tutorials describe the happy path. Yours will describe the Glue-job-can't-reach-S3-because-there's-no-gateway-endpoint problem, with the actual timeout message. That's what people search for, and it's what an interviewer notices.

### A.3 The 12-post plan

**Project 1 — NileCart Lakehouse**

1. **"Your analysts are killing your production database — here's the fix"**
   The OLTP/OLAP split. Two `EXPLAIN ANALYZE` plans side by side from Phase 2. Introduce the medallion architecture and the whole series.
   *Exam: Domain 2 — store design, OLTP vs OLAP.*

2. **"I ran UPDATE on a file in S3 — Apache Iceberg explained by building it"**
   Your strongest technical post. The ACID demo, time travel, schema evolution, hidden partitioning, plus the actual metadata.json contents. Include the Hive-vs-Iceberg table.
   *Exam: Domain 2 — Iceberg, ACID, schema evolution.*

3. **"The pipeline that refuses to publish bad data"**
   Deequ, the quality gate, the Step Functions graph turning red at the right node. Include the deliberately-broken run. End with the Deequ vs Glue Data Quality vs Great Expectations comparison.
   *Exam: Domains 1 & 3 — orchestration, error handling, data quality.*

4. **"Column-level security on a data lake without writing a single S3 policy"**
   Lake Formation. The two-screenshot proof (admin sees the column, analyst doesn't). Include the `IAMAllowedPrincipals` gotcha — that alone will earn you comments.
   *Exam: Domain 4 — governance.*

**Project 2 — PulseRide Streaming**

5. **"Shards, partition keys, and the hot-shard problem"**
   KDS mechanics. Show a deliberately bad partition key causing throttling on one shard, then fix it with a composite key. Include the KDS vs Firehose table.
   *Exam: Domain 1 — streaming ingestion.*

6. **"Event time vs processing time: why your 5-minute window is wrong"**
   Flink windows and watermarks, demonstrated by injecting late records and watching where they land. This is the post that shows you actually understand streaming.
   *Exam: Domain 1 — stream processing.*

7. **"Real-time dashboards: OpenSearch provisioned vs serverless, with the bill"**
   Build both, compare cost, shard sizing, and when each is right.
   *Exam: Domains 2 & 3.*

**Project 3 — MetroGrid Kafka**

8. **"Kafka or Kinesis? I built the same pipeline twice"**
   Direct comparison: partitions vs shards, consumer groups vs KCL, log compaction, retention, cost, ops burden. Likely your highest-traffic post — it's a question everyone searches.
   *Exam: Domain 1.*

9. **"Change data capture with Debezium and MSK Connect"**
   The moment an `UPDATE` in Postgres appears as an event. Connect it to Iceberg `MERGE` in the lake.
   *Exam: Domain 1 — CDC, ingestion patterns.*

**Project 4 — BigWave EMR**

10. **"One task took 47 minutes, the other 199 took 12 seconds: diagnosing Spark skew"**
    Read the Spark UI, find the skew, fix it with AQE and salting. Show the timings.
    *Exam: Domain 3 — troubleshooting and optimisation.*

11. **"EMR Serverless vs EMR on EKS vs EMR on EC2: the same job, three ways"**
    Runtime, cost and operational burden for each. Include the Spot-on-task-nodes cost trick.
    *Exam: Domains 1 & 3.*

**Project 5 — Control Plane**

12. **"Querying my own CloudTrail logs with Athena to find out who read what"**
    Governance and audit as a data problem. Satisfying, unusual, and directly on the exam.
    *Exam: Domain 4.*

Plus a closing post: **"12 projects, 12 weeks, one AWS certification — what I'd tell myself at the start."** Publish it the day you pass.

### A.4 Practical writing workflow

- Draft in Markdown **in the repo**, next to the code (`blog/01-oltp-vs-olap.md`). Code and post stay in sync.
- Take screenshots **as you build**, not after. You will not want to rebuild a Redshift cluster for a screenshot. Keep them in `screenshots/` with descriptive names.
- Keep a `NOTES.md` per project where you paste every error message and its cause the moment it happens. That file *becomes* your "What broke" sections. This is the single highest-leverage habit in this whole plan.
- Write the post the same week you build the phase. Memory of the confusing parts fades fast, and the confusing parts are the valuable content.

---

## Part B — The portfolio website

### B.1 Recommended stack

**Astro + Tailwind, deployed on AWS.**

Why Astro: it's content-first (Markdown/MDX posts are first-class), ships almost no JavaScript so it's genuinely fast, has a built-in content collections API for the blog, and the learning curve is a weekend.

Why deploy on AWS rather than Vercel/Netlify: **the website itself becomes a portfolio piece.** S3 + CloudFront + Route 53 + ACM + a CodePipeline CI/CD, all defined in CloudFormation, is a legitimate AWS demonstration — and it costs about $0.50/month plus the domain.

```
S3 (private, static site)
  ← Origin Access Control ←
CloudFront (CDN, HTTPS, caching)
  ← ACM certificate (free) ←
Route 53 (your domain)
  ↑
GitHub Actions or CodePipeline on push to main
```

### B.2 Site structure

```
/                    Hero: who you are, what you do, the 5 projects as cards
/projects            Grid of all 5, filterable by service tag (Glue, Kinesis, EMR…)
/projects/[slug]     Deep dive: architecture diagram, stack, challenges, repo, live links
/blog                Chronological, filterable by tag and by exam domain
/blog/[slug]         The post
/stack               THE PAGE THAT MATTERS — see below
/about               Bio, certification, CV download, contact
```

### B.3 The `/stack` page — your differentiator

This is the page you specifically asked for, and it's what makes this site better than a generic portfolio. It's an **interactive matrix of every AWS service you've used, linked to where you used it.**

Layout: services grouped by category (Analytics, Storage, Compute, Streaming, Database, Security, Networking, Orchestration, Observability, IaC). Each service is a card showing:

- Service icon and name
- A proficiency indicator (built with it / used it / studied it)
- Which projects used it, as clickable chips
- One line: what you actually did with it
- Links to the relevant blog post and repo folder

Drive the whole page from one data file so it's trivial to update:

```json
// src/data/stack.json
[
  {
    "service": "Apache Iceberg",
    "category": "Storage",
    "level": "built",
    "projects": ["nilecart-lakehouse", "metrogrid-kafka", "bigwave-emr"],
    "summary": "ACID MERGE/DELETE on S3, hidden partitioning, time travel, and compaction via rewrite_data_files.",
    "post": "/blog/iceberg-acid-on-s3",
    "repo": "https://github.com/<you>/aws-data-engineering-portfolio/tree/main/01-nilecart-lakehouse"
  },
  {
    "service": "Amazon Kinesis Data Streams",
    "category": "Streaming",
    "level": "built",
    "projects": ["pulseride-streaming"],
    "summary": "On-demand stream with composite partition keys to eliminate a hot shard; iterator-age alarms.",
    "post": "/blog/shards-and-hot-partitions",
    "repo": "..."
  }
]
```

Add a **filter bar** at the top: click "Streaming" and see only streaming services; click a project name and see only that project's stack. A recruiter or hiring manager can then answer "has this person actually used Flink?" in three seconds. That's the entire job of the page.

Optionally add a small **coverage meter**: "38 of 52 DEA-C01 in-scope services used in a project." It's honest, specific, and memorable.

### B.4 Project page template

Each project page should have, in this order:

1. **The business problem** in two sentences.
2. **The architecture diagram** (large, the logical one).
3. **A results strip** — 3–4 hard numbers (rows processed, query time improvement, cost/month, data scanned reduction).
4. **The stack**, as service chips linking to `/stack`.
5. **Three challenges and how you solved them.** Not "it was hard" — the actual error and the actual fix.
6. **Links:** GitHub repo, the blog posts, and the detailed physical architecture diagram.

### B.5 Build steps

```bash
npm create astro@latest -- --template blog my-portfolio
cd my-portfolio
npx astro add tailwind mdx sitemap
npm run dev
```

Content collections config:
```ts
// src/content/config.ts
import { defineCollection, z } from 'astro:content';

const blog = defineCollection({
  schema: z.object({
    title: z.string(),
    description: z.string(),
    pubDate: z.date(),
    heroImage: z.string().optional(),
    tags: z.array(z.string()),
    project: z.string().optional(),
    examDomain: z.array(z.string()).optional(),
  }),
});

const projects = defineCollection({
  schema: z.object({
    title: z.string(),
    summary: z.string(),
    order: z.number(),
    services: z.array(z.string()),
    diagram: z.string(),
    repo: z.string(),
    results: z.array(z.object({ label: z.string(), value: z.string() })),
  }),
});

export const collections = { blog, projects };
```

### B.6 Deploying on AWS

`infra/website.yaml` (outline — S3 + CloudFront + OAC + ACM):
```yaml
Resources:
  SiteBucket:
    Type: AWS::S3::Bucket
    Properties:
      BucketName: !Ref DomainName
      PublicAccessBlockConfiguration:
        BlockPublicAcls: true
        BlockPublicPolicy: true
        IgnorePublicAcls: true
        RestrictPublicBuckets: true      # private bucket; CloudFront reaches it via OAC

  OAC:
    Type: AWS::CloudFront::OriginAccessControl
    Properties:
      OriginAccessControlConfig:
        Name: !Sub '${DomainName}-oac'
        OriginAccessControlOriginType: s3
        SigningBehavior: always
        SigningProtocol: sigv4

  Distribution:
    Type: AWS::CloudFront::Distribution
    Properties:
      DistributionConfig:
        Enabled: true
        DefaultRootObject: index.html
        Aliases: [!Ref DomainName]
        ViewerCertificate:
          AcmCertificateArn: !Ref Certificate    # MUST be in us-east-1 for CloudFront
          SslSupportMethod: sni-only
          MinimumProtocolVersion: TLSv1.2_2021
        Origins:
          - Id: S3Origin
            DomainName: !GetAtt SiteBucket.RegionalDomainName
            OriginAccessControlId: !GetAtt OAC.Id
            S3OriginConfig: { OriginAccessIdentity: '' }
        DefaultCacheBehavior:
          TargetOriginId: S3Origin
          ViewerProtocolPolicy: redirect-to-https
          Compress: true
          CachePolicyId: 658327ea-f89d-4fab-a63d-7e88639e58f6   # CachingOptimized
        CustomErrorResponses:
          - ErrorCode: 404
            ResponseCode: 404
            ResponsePagePath: /404.html
        PriceClass: PriceClass_100        # NA + EU only; cheapest
```

Deploy script:
```bash
npm run build
aws s3 sync ./dist s3://$DOMAIN --delete
aws cloudfront create-invalidation --distribution-id $DIST_ID --paths "/*"
```

GitHub Actions (`.github/workflows/deploy.yml`) — use **OIDC**, not access keys:
```yaml
name: Deploy site
on:
  push: { branches: [main] }
permissions: { id-token: write, contents: read }
jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
        with: { node-version: 20, cache: npm }
      - run: npm ci && npm run build
      - uses: aws-actions/configure-aws-credentials@v4
        with:
          role-to-assume: arn:aws:iam::<acct>:role/github-actions-deploy
          aws-region: us-east-1
      - run: aws s3 sync ./dist s3://${{ vars.SITE_BUCKET }} --delete
      - run: aws cloudfront create-invalidation --distribution-id ${{ vars.DIST_ID }} --paths "/*"
```

**Mention the OIDC choice on your `/stack` page.** Federating GitHub Actions into IAM instead of storing long-lived access keys is a small detail that signals real security awareness.

### B.7 Domain and cost

- Register a domain in **Route 53** (~$12–15/year for `.com`) or bring one you own.
- ACM certificate: **free**, but for CloudFront it must be requested in **us-east-1** regardless of where anything else lives. This trips up almost everyone.
- Route 53 hosted zone: $0.50/month.
- S3 + CloudFront for a small static site: well under $1/month at portfolio traffic levels.
- **Total: roughly $1/month plus the domain.**

### B.8 Launch checklist

- [ ] Custom domain with HTTPS working, `www` redirecting to apex
- [ ] All 5 project pages with diagrams and results numbers
- [ ] At least 4 published posts before you share the link anywhere
- [ ] `/stack` page complete and filterable
- [ ] Every GitHub repo has a real README with the architecture diagram at the top
- [ ] Lighthouse score above 95 (Astro should give you this nearly free)
- [ ] Open Graph images so links look good when shared on LinkedIn
- [ ] Plausible or CloudFront logs → Athena for analytics (**and blog about that** — analysing your own site's access logs with Athena is a nice, self-referential final post)
- [ ] CV as a downloadable PDF
- [ ] LinkedIn headline and featured section point to the site

---

## Part C — Sequencing the writing with the building

The mistake to avoid is building for 12 weeks and then trying to write 12 posts from memory. Do this instead:

| While you're doing… | Also do… |
|---|---|
| Phase 0–1 of any project | Start the `NOTES.md`, save every error verbatim |
| Any phase that produces a screenshot | Save it immediately, named descriptively |
| Finishing a project phase | Write the post's "What broke" section while it's fresh |
| Finishing a whole project | Write and publish the 2–3 posts that week |
| Week 12 | Site polish, `/stack` page, launch post |

Build the website skeleton in **week 1**, not week 12 — even with just one post on it. An empty site you can publish into is what makes weekly publishing actually happen.
