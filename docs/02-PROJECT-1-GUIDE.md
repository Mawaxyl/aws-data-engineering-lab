# Project 1 — NileCart Retail Lakehouse
### A complete, step-by-step batch data platform on AWS

**Business story (use this framing in your blog and interviews):**
> NileCart is a marketplace connecting thousands of small sellers to customers across Brazil. Orders live in a Postgres OLTP database. Leadership can't answer basic questions — *"which sellers are missing their delivery SLA?"*, *"what's revenue by category by state?"* — because analysts are running heavy queries against production and slowing down checkout. Build a lakehouse that lifts analytics off the transactional database, guarantees data quality, and serves dashboards to 40 business users.

**What you'll have at the end:** an orchestrated daily pipeline (RDS → S3 bronze → Iceberg silver → Iceberg gold), a data-quality gate that stops bad data, column-level security, Athena and Redshift serving layers, a QuickSight dashboard, CloudWatch alarms, and the whole thing defined in CloudFormation so you can destroy and recreate it.

**Time:** ~3 weeks part-time (about 30 hours).
**Cost if you follow teardown:** $3–8 total.

---

## Table of contents

- [Phase 0 — Setup and data acquisition](#phase-0)
- [Phase 1 — Foundation infrastructure (CloudFormation, VPC, S3, IAM)](#phase-1)
- [Phase 2 — The OLTP source (RDS Postgres)](#phase-2)
- [Phase 3 — Ingestion to bronze (DMS + Glue)](#phase-3)
- [Phase 4 — Bronze → Silver with Iceberg](#phase-4)
- [Phase 5 — Data quality with Deequ](#phase-5)
- [Phase 6 — Silver → Gold (star schema)](#phase-6)
- [Phase 7 — Orchestration with Step Functions](#phase-7)
- [Phase 8 — Governance with Lake Formation](#phase-8)
- [Phase 9 — Serving: Athena + Redshift Serverless](#phase-9)
- [Phase 10 — QuickSight dashboard](#phase-10)
- [Phase 11 — Observability](#phase-11)
- [Phase 12 — Teardown](#phase-12)
- [Exam concepts you just practised](#exam-map)
- [Extensions if you want to go further](#extensions)

---

<a name="phase-0"></a>
## Phase 0 — Setup and data acquisition

### 0.1 Get the data

**Source: the Brazilian E-Commerce Public Dataset by Olist** — 100,000 real orders from 2016–2018, spread across 9 CSV files with genuine foreign-key relationships. This matters: most tutorial datasets are one flat file, which teaches you nothing about joins, dimensions or referential integrity.

**Website:** https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

**Download it:**

Option A — Kaggle CLI (recommended, scriptable):
```bash
pip install kaggle
# Go to kaggle.com → your profile → Settings → API → "Create New Token"
# This downloads kaggle.json. Then:
mkdir -p ~/.kaggle && mv ~/Downloads/kaggle.json ~/.kaggle/
chmod 600 ~/.kaggle/kaggle.json

mkdir -p ~/aws-data-engineering-portfolio/01-nilecart-lakehouse/data && cd $_
kaggle datasets download -d olistbr/brazilian-ecommerce
unzip brazilian-ecommerce.zip
ls -lh
```

Option B — click "Download" on the Kaggle page and unzip manually.

**What you get (~45 MB unzipped):**

| File | Rows | What it is |
|---|---|---|
| `olist_orders_dataset.csv` | 99,441 | Order header: status, purchase/approved/delivered timestamps |
| `olist_order_items_dataset.csv` | 112,650 | Line items: product, seller, price, freight |
| `olist_customers_dataset.csv` | 99,441 | Customer + city/state |
| `olist_products_dataset.csv` | 32,951 | Product attributes, category |
| `olist_sellers_dataset.csv` | 3,095 | Seller + location |
| `olist_order_payments_dataset.csv` | 103,886 | Payment type, instalments, value |
| `olist_order_reviews_dataset.csv` | 99,224 | Review score and comments |
| `olist_geolocation_dataset.csv` | 1,000,163 | Zip prefix → lat/long |
| `product_category_name_translation.csv` | 71 | PT → EN category names |

**Spend 20 minutes exploring it before you build anything.** This is what a real engineer does first:
```bash
pip install duckdb
duckdb
```
```sql
CREATE VIEW orders AS SELECT * FROM read_csv_auto('olist_orders_dataset.csv');
CREATE VIEW items  AS SELECT * FROM read_csv_auto('olist_order_items_dataset.csv');

SELECT order_status, count(*) FROM orders GROUP BY 1 ORDER BY 2 DESC;
SELECT min(order_purchase_timestamp), max(order_purchase_timestamp) FROM orders;
-- how much is missing? this drives your data-quality rules
SELECT
  count(*) AS total,
  count(*) FILTER (WHERE order_delivered_customer_date IS NULL) AS missing_delivery,
  count(*) FILTER (WHERE order_approved_at IS NULL)             AS missing_approval
FROM orders;
-- any orphan line items?
SELECT count(*) FROM items i LEFT JOIN orders o USING(order_id) WHERE o.order_id IS NULL;
```
Write down what you find. Those findings become your Deequ constraints in Phase 5 and the most interesting paragraph of your blog post.

### 0.2 Repo structure

```bash
cd ~/aws-data-engineering-portfolio/01-nilecart-lakehouse
mkdir -p infra src/glue src/lambda src/sql docs screenshots data
git init
cat > .gitignore <<'EOF'
data/*.csv
data/*.zip
.venv/
__pycache__/
*.parquet
EOF
```

### 0.3 Environment variables you'll reuse

```bash
cat > env.sh <<'EOF'
export AWS_PROFILE=awsde
export AWS_REGION=us-east-1
export ACCT=$(aws sts get-caller-identity --query Account --output text)
export PROJECT=nilecart
export BUCKET=${PROJECT}-lake-${ACCT}
EOF
source env.sh && echo "Account: $ACCT | Bucket: $BUCKET"
```

---

<a name="phase-1"></a>
## Phase 1 — Foundation infrastructure

Everything here is CloudFormation, so Phase 12 (teardown) is one command.

### 1.1 The network stack

`infra/00-network.yaml`:
```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: NileCart - VPC with public/private/data subnets and S3 gateway endpoint

Parameters:
  ProjectName: { Type: String, Default: nilecart }

Resources:
  VPC:
    Type: AWS::EC2::VPC
    Properties:
      CidrBlock: 10.0.0.0/16
      EnableDnsHostnames: true
      EnableDnsSupport: true
      Tags: [{ Key: Name, Value: !Sub '${ProjectName}-vpc' }]

  InternetGateway:
    Type: AWS::EC2::InternetGateway
  AttachIGW:
    Type: AWS::EC2::VPCGatewayAttachment
    Properties: { VpcId: !Ref VPC, InternetGatewayId: !Ref InternetGateway }

  # --- Public subnets (2 AZs) ---
  PublicSubnetA:
    Type: AWS::EC2::Subnet
    Properties:
      VpcId: !Ref VPC
      CidrBlock: 10.0.1.0/24
      AvailabilityZone: !Select [0, !GetAZs '']
      MapPublicIpOnLaunch: true
      Tags: [{ Key: Name, Value: !Sub '${ProjectName}-public-a' }]
  PublicSubnetB:
    Type: AWS::EC2::Subnet
    Properties:
      VpcId: !Ref VPC
      CidrBlock: 10.0.2.0/24
      AvailabilityZone: !Select [1, !GetAZs '']
      MapPublicIpOnLaunch: true
      Tags: [{ Key: Name, Value: !Sub '${ProjectName}-public-b' }]

  # --- Private subnets (Glue, Lambda) ---
  PrivateSubnetA:
    Type: AWS::EC2::Subnet
    Properties:
      VpcId: !Ref VPC
      CidrBlock: 10.0.11.0/24
      AvailabilityZone: !Select [0, !GetAZs '']
      Tags: [{ Key: Name, Value: !Sub '${ProjectName}-private-a' }]
  PrivateSubnetB:
    Type: AWS::EC2::Subnet
    Properties:
      VpcId: !Ref VPC
      CidrBlock: 10.0.12.0/24
      AvailabilityZone: !Select [1, !GetAZs '']
      Tags: [{ Key: Name, Value: !Sub '${ProjectName}-private-b' }]

  # --- Route tables ---
  PublicRouteTable:
    Type: AWS::EC2::RouteTable
    Properties: { VpcId: !Ref VPC, Tags: [{ Key: Name, Value: !Sub '${ProjectName}-rt-public' }] }
  PublicRoute:
    Type: AWS::EC2::Route
    DependsOn: AttachIGW
    Properties:
      RouteTableId: !Ref PublicRouteTable
      DestinationCidrBlock: 0.0.0.0/0        # <-- THIS is what makes a subnet public
      GatewayId: !Ref InternetGateway
  PublicAssocA:
    Type: AWS::EC2::SubnetRouteTableAssociation
    Properties: { SubnetId: !Ref PublicSubnetA, RouteTableId: !Ref PublicRouteTable }
  PublicAssocB:
    Type: AWS::EC2::SubnetRouteTableAssociation
    Properties: { SubnetId: !Ref PublicSubnetB, RouteTableId: !Ref PublicRouteTable }

  PrivateRouteTable:
    Type: AWS::EC2::RouteTable
    Properties: { VpcId: !Ref VPC, Tags: [{ Key: Name, Value: !Sub '${ProjectName}-rt-private' }] }
  PrivateAssocA:
    Type: AWS::EC2::SubnetRouteTableAssociation
    Properties: { SubnetId: !Ref PrivateSubnetA, RouteTableId: !Ref PrivateRouteTable }
  PrivateAssocB:
    Type: AWS::EC2::SubnetRouteTableAssociation
    Properties: { SubnetId: !Ref PrivateSubnetB, RouteTableId: !Ref PrivateRouteTable }

  # --- S3 gateway endpoint: FREE, and replaces a $32/month NAT Gateway ---
  S3Endpoint:
    Type: AWS::EC2::VPCEndpoint
    Properties:
      VpcId: !Ref VPC
      ServiceName: !Sub 'com.amazonaws.${AWS::Region}.s3'
      VpcEndpointType: Gateway
      RouteTableIds: [!Ref PrivateRouteTable, !Ref PublicRouteTable]

  # --- Security groups ---
  GlueSecurityGroup:
    Type: AWS::EC2::SecurityGroup
    Properties:
      GroupDescription: Glue connection SG - self-referencing is REQUIRED by Glue
      VpcId: !Ref VPC
      SecurityGroupEgress:
        - { IpProtocol: -1, CidrIp: 0.0.0.0/0 }
  GlueSelfIngress:
    Type: AWS::EC2::SecurityGroupIngress
    Properties:
      GroupId: !Ref GlueSecurityGroup
      IpProtocol: -1
      SourceSecurityGroupId: !Ref GlueSecurityGroup   # Glue requires this self-rule

  RDSSecurityGroup:
    Type: AWS::EC2::SecurityGroup
    Properties:
      GroupDescription: Postgres - only from Glue SG
      VpcId: !Ref VPC
      SecurityGroupIngress:
        - IpProtocol: tcp
          FromPort: 5432
          ToPort: 5432
          SourceSecurityGroupId: !Ref GlueSecurityGroup   # reference the SG, never an IP

  DBSubnetGroup:
    Type: AWS::RDS::DBSubnetGroup
    Properties:
      DBSubnetGroupDescription: NileCart private subnets
      SubnetIds: [!Ref PrivateSubnetA, !Ref PrivateSubnetB]

Outputs:
  VpcId:            { Value: !Ref VPC,               Export: { Name: !Sub '${ProjectName}-vpc-id' } }
  PrivateSubnetA:   { Value: !Ref PrivateSubnetA,    Export: { Name: !Sub '${ProjectName}-private-a' } }
  PrivateSubnetB:   { Value: !Ref PrivateSubnetB,    Export: { Name: !Sub '${ProjectName}-private-b' } }
  GlueSG:           { Value: !Ref GlueSecurityGroup, Export: { Name: !Sub '${ProjectName}-glue-sg' } }
  RDSSG:            { Value: !Ref RDSSecurityGroup,  Export: { Name: !Sub '${ProjectName}-rds-sg' } }
  DBSubnetGroup:    { Value: !Ref DBSubnetGroup,     Export: { Name: !Sub '${ProjectName}-db-subnets' } }
```

Deploy:
```bash
source env.sh
aws cloudformation deploy \
  --template-file infra/00-network.yaml \
  --stack-name ${PROJECT}-network \
  --parameter-overrides ProjectName=$PROJECT
```

**Go look at it in the console.** VPC → Your VPCs → Subnets → Route Tables. Click the private route table and confirm there are exactly two routes: `local` and the S3 prefix list to the endpoint. *That is the picture of "private subnet with S3 access and no internet."* Screenshot it — it's your blog's networking diagram.

### 1.2 The storage and catalog stack

`infra/01-storage.yaml`:
```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: NileCart - S3 lake, KMS key, Glue databases

Parameters:
  ProjectName: { Type: String, Default: nilecart }

Resources:
  LakeKey:
    Type: AWS::KMS::Key
    Properties:
      Description: NileCart data lake CMK
      EnableKeyRotation: true
      KeyPolicy:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal: { AWS: !Sub 'arn:aws:iam::${AWS::AccountId}:root' }
            Action: 'kms:*'
            Resource: '*'
  LakeKeyAlias:
    Type: AWS::KMS::Alias
    Properties: { AliasName: !Sub 'alias/${ProjectName}-lake', TargetKeyId: !Ref LakeKey }

  LakeBucket:
    Type: AWS::S3::Bucket
    DeletionPolicy: Delete
    Properties:
      BucketName: !Sub '${ProjectName}-lake-${AWS::AccountId}'
      VersioningConfiguration: { Status: Enabled }
      BucketEncryption:
        ServerSideEncryptionConfiguration:
          - BucketKeyEnabled: true            # cuts KMS request cost ~99%
            ServerSideEncryptionByDefault:
              SSEAlgorithm: aws:kms
              KMSMasterKeyID: !Ref LakeKey
      PublicAccessBlockConfiguration:
        BlockPublicAcls: true
        BlockPublicPolicy: true
        IgnorePublicAcls: true
        RestrictPublicBuckets: true
      OwnershipControls:
        Rules: [{ ObjectOwnership: BucketOwnerEnforced }]
      LifecycleConfiguration:
        Rules:
          - Id: AbortIncompleteMPU
            Status: Enabled
            AbortIncompleteMultipartUpload: { DaysAfterInitiation: 7 }
          - Id: ExpireAthenaResults
            Status: Enabled
            Prefix: athena-results/
            ExpirationInDays: 7
          - Id: TransitionBronze
            Status: Enabled
            Prefix: bronze/
            Transitions: [{ StorageClass: INTELLIGENT_TIERING, TransitionInDays: 30 }]

  BronzeDB:
    Type: AWS::Glue::Database
    Properties:
      CatalogId: !Ref AWS::AccountId
      DatabaseInput: { Name: !Sub '${ProjectName}_bronze' }
  SilverDB:
    Type: AWS::Glue::Database
    Properties:
      CatalogId: !Ref AWS::AccountId
      DatabaseInput: { Name: !Sub '${ProjectName}_silver' }
  GoldDB:
    Type: AWS::Glue::Database
    Properties:
      CatalogId: !Ref AWS::AccountId
      DatabaseInput: { Name: !Sub '${ProjectName}_gold' }

  AthenaWorkGroup:
    Type: AWS::Athena::WorkGroup
    Properties:
      Name: !Sub '${ProjectName}-wg'
      State: ENABLED
      WorkGroupConfiguration:
        EnforceWorkGroupConfiguration: true
        PublishCloudWatchMetricsEnabled: true
        BytesScannedCutoffPerQuery: 1073741824      # 1 GB hard cap = your cost guardrail
        ResultConfiguration:
          OutputLocation: !Sub 's3://${ProjectName}-lake-${AWS::AccountId}/athena-results/'

Outputs:
  LakeBucket: { Value: !Ref LakeBucket, Export: { Name: !Sub '${ProjectName}-bucket' } }
  LakeKeyArn: { Value: !GetAtt LakeKey.Arn, Export: { Name: !Sub '${ProjectName}-kms-arn' } }
```

```bash
aws cloudformation deploy --template-file infra/01-storage.yaml \
  --stack-name ${PROJECT}-storage --parameter-overrides ProjectName=$PROJECT
```

> **`BytesScannedCutoffPerQuery: 1GB`** is the most useful line in this template. A careless `SELECT *` on a badly-partitioned table can scan terabytes. This makes that impossible.

### 1.3 The IAM stack

`infra/02-iam.yaml`:
```yaml
AWSTemplateFormatVersion: '2010-09-09'
Description: NileCart - least-privilege roles

Parameters:
  ProjectName: { Type: String, Default: nilecart }

Resources:
  GlueJobRole:
    Type: AWS::IAM::Role
    Properties:
      RoleName: !Sub '${ProjectName}-glue-role'
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal: { Service: glue.amazonaws.com }
            Action: sts:AssumeRole
      ManagedPolicyArns:
        - arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
      Policies:
        - PolicyName: LakeAccess
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action: ['s3:GetObject','s3:PutObject','s3:DeleteObject']
                Resource: !Sub 'arn:aws:s3:::${ProjectName}-lake-${AWS::AccountId}/*'
              - Effect: Allow
                Action: ['s3:ListBucket','s3:GetBucketLocation']
                Resource: !Sub 'arn:aws:s3:::${ProjectName}-lake-${AWS::AccountId}'
              - Effect: Allow
                Action: ['kms:Decrypt','kms:GenerateDataKey','kms:DescribeKey']
                Resource: !ImportValue
                  'Fn::Sub': '${ProjectName}-kms-arn'
              - Effect: Allow
                Action: ['secretsmanager:GetSecretValue']
                Resource: !Sub 'arn:aws:secretsmanager:${AWS::Region}:${AWS::AccountId}:secret:*nilecart*'

  StepFunctionsRole:
    Type: AWS::IAM::Role
    Properties:
      RoleName: !Sub '${ProjectName}-sfn-role'
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal: { Service: states.amazonaws.com }
            Action: sts:AssumeRole
      Policies:
        - PolicyName: RunPipeline
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action: ['glue:StartJobRun','glue:GetJobRun','glue:GetJobRuns','glue:BatchStopJobRun']
                Resource: !Sub 'arn:aws:glue:${AWS::Region}:${AWS::AccountId}:job/${ProjectName}-*'
              - Effect: Allow
                Action: ['sns:Publish']
                Resource: !Sub 'arn:aws:sns:${AWS::Region}:${AWS::AccountId}:${ProjectName}-alerts'
              - Effect: Allow
                Action: ['events:PutTargets','events:PutRule','events:DescribeRule']
                Resource: '*'

  AnalystRole:
    Type: AWS::IAM::Role
    Properties:
      RoleName: !Sub '${ProjectName}-analyst-role'
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal: { AWS: !Sub 'arn:aws:iam::${AWS::AccountId}:root' }
            Action: sts:AssumeRole
      Policies:
        - PolicyName: AthenaRead
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action: ['athena:StartQueryExecution','athena:GetQueryExecution',
                         'athena:GetQueryResults','athena:GetWorkGroup']
                Resource: '*'
              - Effect: Allow
                Action: ['s3:GetObject','s3:PutObject','s3:ListBucket']
                Resource:
                  - !Sub 'arn:aws:s3:::${ProjectName}-lake-${AWS::AccountId}/athena-results/*'
                  - !Sub 'arn:aws:s3:::${ProjectName}-lake-${AWS::AccountId}'
              # NOTE: deliberately NO direct s3 access to silver/gold.
              # Lake Formation will vend those credentials — that's the point of Phase 8.

  AlertTopic:
    Type: AWS::SNS::Topic
    Properties:
      TopicName: !Sub '${ProjectName}-alerts'
      DisplayName: NileCart Pipeline Alerts

Outputs:
  GlueRoleArn: { Value: !GetAtt GlueJobRole.Arn, Export: { Name: !Sub '${ProjectName}-glue-role-arn' } }
  SfnRoleArn:  { Value: !GetAtt StepFunctionsRole.Arn, Export: { Name: !Sub '${ProjectName}-sfn-role-arn' } }
  AlertTopic:  { Value: !Ref AlertTopic, Export: { Name: !Sub '${ProjectName}-alert-topic' } }
```

```bash
aws cloudformation deploy --template-file infra/02-iam.yaml \
  --stack-name ${PROJECT}-iam --parameter-overrides ProjectName=$PROJECT \
  --capabilities CAPABILITY_NAMED_IAM

# subscribe your email and click the confirmation link
aws sns subscribe --topic-arn arn:aws:sns:$AWS_REGION:$ACCT:${PROJECT}-alerts \
  --protocol email --notification-endpoint mukhyolakunle@gmail.com
```

---

<a name="phase-2"></a>
## Phase 2 — The OLTP source

Most tutorials upload CSVs straight to S3. **Don't.** Loading the data into a real relational database first is what makes this project realistic: you get to practise JDBC extraction, CDC, and the OLTP-vs-OLAP contrast that the exam cares about.

### 2.1 Start locally (free, fast)

```bash
docker run -d --name nilecart-pg \
  -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=nilecart \
  -p 5432:5432 postgres:16 \
  -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4
```

`src/sql/01_schema.sql` — a properly normalised OLTP schema:
```sql
CREATE SCHEMA IF NOT EXISTS shop;

CREATE TABLE shop.customers (
  customer_id              VARCHAR(50) PRIMARY KEY,
  customer_unique_id       VARCHAR(50) NOT NULL,
  customer_zip_code_prefix VARCHAR(10),
  customer_city            VARCHAR(100),
  customer_state           CHAR(2)
);

CREATE TABLE shop.sellers (
  seller_id              VARCHAR(50) PRIMARY KEY,
  seller_zip_code_prefix VARCHAR(10),
  seller_city            VARCHAR(100),
  seller_state           CHAR(2)
);

CREATE TABLE shop.products (
  product_id                 VARCHAR(50) PRIMARY KEY,
  product_category_name      VARCHAR(100),
  product_name_lenght        INT,
  product_description_lenght INT,
  product_photos_qty         INT,
  product_weight_g           INT,
  product_length_cm          INT,
  product_height_cm          INT,
  product_width_cm           INT
);

CREATE TABLE shop.orders (
  order_id                      VARCHAR(50) PRIMARY KEY,
  customer_id                   VARCHAR(50) NOT NULL REFERENCES shop.customers(customer_id),
  order_status                  VARCHAR(20) NOT NULL,
  order_purchase_timestamp      TIMESTAMP   NOT NULL,
  order_approved_at             TIMESTAMP,
  order_delivered_carrier_date  TIMESTAMP,
  order_delivered_customer_date TIMESTAMP,
  order_estimated_delivery_date TIMESTAMP,
  updated_at                    TIMESTAMP DEFAULT now()   -- watermark column for incremental loads
);

CREATE TABLE shop.order_items (
  order_id            VARCHAR(50) REFERENCES shop.orders(order_id),
  order_item_id       INT,
  product_id          VARCHAR(50) REFERENCES shop.products(product_id),
  seller_id           VARCHAR(50) REFERENCES shop.sellers(seller_id),
  shipping_limit_date TIMESTAMP,
  price               NUMERIC(12,2) CHECK (price >= 0),
  freight_value       NUMERIC(12,2) CHECK (freight_value >= 0),
  PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE shop.order_payments (
  order_id             VARCHAR(50) REFERENCES shop.orders(order_id),
  payment_sequential   INT,
  payment_type         VARCHAR(30),
  payment_installments INT,
  payment_value        NUMERIC(12,2),
  PRIMARY KEY (order_id, payment_sequential)
);

CREATE TABLE shop.order_reviews (
  review_id               VARCHAR(50),
  order_id                VARCHAR(50),
  review_score            INT CHECK (review_score BETWEEN 1 AND 5),
  review_comment_title    TEXT,
  review_comment_message  TEXT,
  review_creation_date    TIMESTAMP,
  review_answer_timestamp TIMESTAMP,
  PRIMARY KEY (review_id, order_id)
);

-- OLTP indexes: point lookups and FK joins
CREATE INDEX idx_orders_customer   ON shop.orders(customer_id);
CREATE INDEX idx_orders_status     ON shop.orders(order_status);
CREATE INDEX idx_orders_updated_at ON shop.orders(updated_at);   -- the incremental-load index
CREATE INDEX idx_items_product     ON shop.order_items(product_id);
CREATE INDEX idx_items_seller      ON shop.order_items(seller_id);
```

Load it (`src/load_local.py`):
```python
import pandas as pd, sqlalchemy as sa, pathlib

eng = sa.create_engine("postgresql+psycopg2://postgres:pw@localhost:5432/nilecart")
D = pathlib.Path("data")

# Order matters — parents before children, because of the foreign keys
plan = [
    ("olist_customers_dataset.csv", "customers"),
    ("olist_sellers_dataset.csv",   "sellers"),
    ("olist_products_dataset.csv",  "products"),
    ("olist_orders_dataset.csv",    "orders"),
    ("olist_order_items_dataset.csv",    "order_items"),
    ("olist_order_payments_dataset.csv", "order_payments"),
    ("olist_order_reviews_dataset.csv",  "order_reviews"),
]

with eng.begin() as c:
    c.exec_driver_sql(open("src/sql/01_schema.sql").read())

for fname, table in plan:
    df = pd.read_csv(D / fname)
    # products has real NaNs in integer columns — a genuine data-quality issue to note
    df = df.where(pd.notnull(df), None)
    df.to_sql(table, eng, schema="shop", if_exists="append", index=False,
              chunksize=5000, method="multi")
    print(f"{table:20s} {len(df):>8,} rows")
```

```bash
pip install pandas sqlalchemy psycopg2-binary
python src/load_local.py
```

**Prove the OLTP/OLAP point right now.** Run this in Postgres:
```sql
EXPLAIN ANALYZE SELECT * FROM shop.orders WHERE customer_id = '06b8999e2fba1a1fbc88172c00ba8bc7';
-- Index Scan, ~0.05 ms  → this is what OLTP is for

EXPLAIN ANALYZE
SELECT c.customer_state, date_trunc('month', o.order_purchase_timestamp) AS m,
       sum(i.price) AS revenue
FROM shop.orders o
JOIN shop.customers c USING (customer_id)
JOIN shop.order_items i USING (order_id)
GROUP BY 1,2;
-- Seq Scan + Hash Join + Sort, seconds → this is what kills your production database
```
**Screenshot both plans.** That contrast is the opening of your blog post and the justification for the entire project.

### 2.2 Then move it to RDS

```bash
source env.sh
aws rds create-db-instance \
  --db-instance-identifier ${PROJECT}-oltp \
  --db-instance-class db.t4g.micro \
  --engine postgres --engine-version 16.3 \
  --master-username postgres --manage-master-user-password \
  --allocated-storage 20 --storage-type gp3 --storage-encrypted \
  --db-subnet-group-name $(aws cloudformation describe-stacks --stack-name ${PROJECT}-network \
      --query "Stacks[0].Outputs[?OutputKey=='DBSubnetGroup'].OutputValue" --output text) \
  --vpc-security-group-ids $(aws cloudformation describe-stacks --stack-name ${PROJECT}-network \
      --query "Stacks[0].Outputs[?OutputKey=='RDSSG'].OutputValue" --output text) \
  --backup-retention-period 1 --no-publicly-accessible --no-multi-az

aws rds wait db-instance-available --db-instance-identifier ${PROJECT}-oltp
aws rds describe-db-instances --db-instance-identifier ${PROJECT}-oltp \
  --query 'DBInstances[0].[Endpoint.Address,MasterUserSecret.SecretArn]' --output text
```

Note `--manage-master-user-password`: no password in your shell history, no password in CloudFormation, rotation available. **Say this in your blog** — it's a small thing that signals you know what you're doing.

Because RDS is in a private subnet with no public access, load it from a Glue job (Phase 3) rather than from your laptop. If you want direct access for exploration, use **Session Manager port forwarding** through a tiny EC2 bastion, or temporarily set `--publicly-accessible` with your IP allowlisted — and revert it.

**Budget note:** `db.t4g.micro` is ~$12/month if left running. If you're on the RDS free tier it's free for 12 months. Either way: `aws rds delete-db-instance --db-instance-identifier ${PROJECT}-oltp --skip-final-snapshot` when the phase is done. You can rebuild it in 8 minutes.

---

<a name="phase-3"></a>
## Phase 3 — Ingestion to bronze

**Goal:** land an immutable, partitioned copy of each source table in `s3://.../bronze/`.

Two paths — build both, because the exam tests the difference:

### Path A — Glue JDBC batch extract (the everyday method)

`src/glue/01_rds_to_bronze.py`:
```python
import sys
from datetime import datetime
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
import boto3, json

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "SECRET_ARN", "DB_HOST", "TABLES"])
sc = SparkContext(); glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)

secret = json.loads(boto3.client("secretsmanager")
                    .get_secret_value(SecretId=args["SECRET_ARN"])["SecretString"])

jdbc_url = f"jdbc:postgresql://{args['DB_HOST']}:5432/nilecart"
props = {"user": secret["username"], "password": secret["password"],
         "driver": "org.postgresql.Driver"}

ingest_date = datetime.utcnow().strftime("%Y-%m-%d")

for table in args["TABLES"].split(","):
    table = table.strip()
    print(f"--- extracting shop.{table} ---")

    df = (spark.read
          .jdbc(url=jdbc_url, table=f"shop.{table}", properties=props,
                # parallel read: 4 connections partitioned on a numeric/hash column
                # (skip these for small tables; shown here because it's the exam-relevant bit)
                ))

    out = f"s3://{args['BUCKET']}/bronze/{table}/ingest_date={ingest_date}/"
    (df.withColumn("_ingested_at", F.current_timestamp())
       .withColumn("_source", F.lit("rds-postgres"))
       .repartition(4)                      # 4 files, each a reasonable size
       .write.mode("overwrite")
       .parquet(out))
    print(f"    wrote {df.count():,} rows -> {out}")

job.commit()
```

**On parallel JDBC reads** — a real interview topic. A plain `spark.read.jdbc()` uses **one connection and one executor**, no matter how big your cluster. To parallelise you must give Spark a partition column and bounds:
```python
df = spark.read.jdbc(
    url=jdbc_url, table="shop.order_items", properties=props,
    column="order_item_id", lowerBound=1, upperBound=25, numPartitions=8)
```
Spark then issues 8 queries with different `WHERE order_item_id BETWEEN ...` ranges. Without this, a 500GB table extract runs single-threaded forever, and "why is my Glue job slow reading from RDS?" has exactly this answer.

Register and run the job:
```bash
source env.sh
aws s3 cp src/glue/01_rds_to_bronze.py s3://$BUCKET/scripts/

GLUE_ROLE=$(aws cloudformation describe-stacks --stack-name ${PROJECT}-iam \
  --query "Stacks[0].Outputs[?OutputKey=='GlueRoleArn'].OutputValue" --output text)

aws glue create-job --name ${PROJECT}-rds-to-bronze \
  --role $GLUE_ROLE --glue-version 5.0 \
  --number-of-workers 2 --worker-type G.1X --timeout 20 \
  --command "Name=glueetl,ScriptLocation=s3://$BUCKET/scripts/01_rds_to_bronze.py,PythonVersion=3" \
  --connections "Connections=${PROJECT}-rds-conn" \
  --default-arguments "{
    \"--BUCKET\":\"$BUCKET\",
    \"--DB_HOST\":\"<your-rds-endpoint>\",
    \"--SECRET_ARN\":\"<your-secret-arn>\",
    \"--TABLES\":\"customers,sellers,products,orders,order_items,order_payments,order_reviews\",
    \"--job-bookmark-option\":\"job-bookmark-enable\",
    \"--enable-metrics\":\"true\",
    \"--enable-continuous-cloudwatch-log\":\"true\"
  }"

aws glue start-job-run --job-name ${PROJECT}-rds-to-bronze
```

**`--timeout 20` is not optional.** The Glue default is 2,880 minutes (48 hours). One hung job at that default is a genuinely expensive mistake.

You'll also need a **Glue Connection** so the job can reach RDS in your VPC:
```bash
aws glue create-connection --connection-input "{
  \"Name\":\"${PROJECT}-rds-conn\",
  \"ConnectionType\":\"JDBC\",
  \"ConnectionProperties\":{
    \"JDBC_CONNECTION_URL\":\"jdbc:postgresql://<endpoint>:5432/nilecart\",
    \"SECRET_ID\":\"<secret-arn>\",
    \"JDBC_ENFORCE_SSL\":\"true\"},
  \"PhysicalConnectionRequirements\":{
    \"SubnetId\":\"<private-subnet-a>\",
    \"SecurityGroupIdList\":[\"<glue-sg>\"],
    \"AvailabilityZone\":\"us-east-1a\"}}"
```

> **Troubleshooting note worth blogging:** if this job hangs and then fails with a connection timeout, it is almost always one of three things — (1) the Glue SG has no self-referencing inbound rule, (2) the RDS SG doesn't allow 5432 *from the Glue SG*, or (3) there's no S3 gateway endpoint on the private route table, so Glue can't fetch its own libraries. That third one is the sneaky one, and it's an exam scenario.

### Path B — AWS DMS (the CDC method)

DMS replicates from a source database with **full load + ongoing CDC**, reading the Postgres WAL. Use it when you need continuous replication rather than a nightly snapshot.

```bash
aws dms create-replication-instance \
  --replication-instance-identifier ${PROJECT}-dms \
  --replication-instance-class dms.t3.micro \
  --allocated-storage 20 --no-publicly-accessible \
  --replication-subnet-group-identifier ${PROJECT}-dms-subnets
```
Then create source and target endpoints and a task with `MigrationType=full-load-and-cdc`, targeting S3 in Parquet format. DMS writes a `Op` column (`I`/`U`/`D`) alongside each row — that's the change type your silver-layer `MERGE` uses.

**Cost warning:** a DMS replication instance runs continuously. Run this path for one afternoon to see it work, screenshot the task statistics, and delete it. `dms.t3.micro` is ~$0.018/hr — trivial for a day, ~$13/month if forgotten.

**Verify bronze:**
```bash
aws s3 ls s3://$BUCKET/bronze/ --recursive --human-readable --summarize | tail -20
```

---

<a name="phase-4"></a>
## Phase 4 — Bronze → Silver with Iceberg

This is the heart of the project. Silver is where raw becomes trustworthy: typed, deduplicated, validated, conformed — and stored in **Iceberg** so it supports updates, deletes, schema evolution and time travel.

### 4.1 Develop locally first

Do not iterate on this in Glue. Every mistake costs 8 minutes of cluster startup. Use the Glue Docker image:
```bash
docker run -it --rm \
  -v ~/.aws:/home/glue_user/.aws \
  -v $PWD:/home/glue_user/workspace/ \
  -e AWS_PROFILE=awsde -e AWS_REGION=us-east-1 -e DISABLE_SSL=true \
  -p 4040:4040 --name glue_local \
  public.ecr.aws/glue/aws-glue-libs:5 pyspark
```
Spark UI: `localhost:4040`. Iterate here until the logic is right, *then* deploy.

### 4.2 The silver job

`src/glue/02_bronze_to_silver.py`:
```python
import sys
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F, Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET", "INGEST_DATE"])
BUCKET, INGEST_DATE = args["BUCKET"], args["INGEST_DATE"]

sc = SparkContext(); glueContext = GlueContext(sc)
spark = glueContext.spark_session

# --- Iceberg + Glue Catalog wiring ---
spark.conf.set("spark.sql.extensions",
               "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
spark.conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.warehouse", f"s3://{BUCKET}/silver/")
spark.conf.set("spark.sql.catalog.glue_catalog.catalog-impl",
               "org.apache.iceberg.aws.glue.GlueCatalog")
spark.conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

job = Job(glueContext); job.init(args["JOB_NAME"], args)

def bronze(table):
    return spark.read.parquet(f"s3://{BUCKET}/bronze/{table}/ingest_date={INGEST_DATE}/")

def upsert(df, table, keys, partition_sql=None):
    """Create the Iceberg table if absent, otherwise MERGE. This is the ACID part."""
    full = f"glue_catalog.nilecart_silver.{table}"
    if not spark.catalog.tableExists(full):
        writer = df.writeTo(full).tableProperty("format-version", "2") \
                   .tableProperty("write.parquet.compression-codec", "snappy")
        if partition_sql:
            spark.sql(f"SELECT 1")  # partitioning applied below via DDL for clarity
        writer.create()
        if partition_sql:
            spark.sql(f"ALTER TABLE {full} ADD PARTITION FIELD {partition_sql}")
    else:
        df.createOrReplaceTempView("staged")
        on = " AND ".join([f"t.{k} = s.{k}" for k in keys])
        cols = df.columns
        set_clause = ", ".join([f"t.{c} = s.{c}" for c in cols if c not in keys])
        spark.sql(f"""
            MERGE INTO {full} t USING staged s ON {on}
            WHEN MATCHED THEN UPDATE SET {set_clause}
            WHEN NOT MATCHED THEN INSERT *
        """)
    print(f"  ✓ {table}: {df.count():,} rows")

# ---------- customers ----------
customers = (bronze("customers")
  .select(
      F.col("customer_id").cast("string"),
      F.col("customer_unique_id").cast("string"),
      F.lpad(F.col("customer_zip_code_prefix").cast("string"), 5, "0").alias("customer_zip"),
      F.initcap(F.trim(F.col("customer_city"))).alias("customer_city"),
      F.upper(F.trim(F.col("customer_state"))).alias("customer_state"))
  .filter(F.col("customer_id").isNotNull())
  .dropDuplicates(["customer_id"]))
upsert(customers, "customers", ["customer_id"])

# ---------- products (with the PT→EN category join) ----------
translation = (spark.read.parquet(f"s3://{BUCKET}/bronze/category_translation/")
               if False else None)   # optional: load the translation CSV to bronze too

products = (bronze("products")
  .select(
      F.col("product_id").cast("string"),
      F.coalesce(F.col("product_category_name"), F.lit("unknown")).alias("category_pt"),
      F.col("product_weight_g").cast("int"),
      F.col("product_length_cm").cast("int"),
      F.col("product_height_cm").cast("int"),
      F.col("product_width_cm").cast("int"))
  .withColumn("volume_cm3",
      F.col("product_length_cm") * F.col("product_height_cm") * F.col("product_width_cm"))
  .dropDuplicates(["product_id"]))
upsert(products, "products", ["product_id"])

# ---------- sellers ----------
sellers = (bronze("sellers")
  .select(
      F.col("seller_id").cast("string"),
      F.lpad(F.col("seller_zip_code_prefix").cast("string"), 5, "0").alias("seller_zip"),
      F.initcap(F.trim(F.col("seller_city"))).alias("seller_city"),
      F.upper(F.trim(F.col("seller_state"))).alias("seller_state"))
  .dropDuplicates(["seller_id"]))
upsert(sellers, "sellers", ["seller_id"])

# ---------- orders: the interesting one ----------
raw_orders = bronze("orders")

# Deduplicate by keeping the latest version of each order (a real CDC pattern)
w = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc())

orders = (raw_orders
  .withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")
  .select(
      F.col("order_id").cast("string"),
      F.col("customer_id").cast("string"),
      F.lower(F.trim(F.col("order_status"))).alias("order_status"),
      F.to_timestamp("order_purchase_timestamp").alias("purchased_at"),
      F.to_timestamp("order_approved_at").alias("approved_at"),
      F.to_timestamp("order_delivered_carrier_date").alias("shipped_at"),
      F.to_timestamp("order_delivered_customer_date").alias("delivered_at"),
      F.to_timestamp("order_estimated_delivery_date").alias("estimated_delivery_at"))
  # derived business measures — this is where raw data becomes useful
  .withColumn("delivery_days",
      F.when(F.col("delivered_at").isNotNull(),
             F.datediff("delivered_at", "purchased_at")))
  .withColumn("approval_hours",
      F.when(F.col("approved_at").isNotNull(),
             (F.unix_timestamp("approved_at") - F.unix_timestamp("purchased_at")) / 3600))
  .withColumn("sla_days", F.datediff("estimated_delivery_at", "purchased_at"))
  .withColumn("is_late",
      F.when(F.col("delivered_at").isNull(), None)
       .otherwise(F.col("delivered_at") > F.col("estimated_delivery_at")))
  .withColumn("days_late",
      F.when(F.col("is_late") == True,
             F.datediff("delivered_at", "estimated_delivery_at")).otherwise(0))
  .withColumn("purchase_date", F.to_date("purchased_at"))
  .filter(F.col("order_id").isNotNull() & F.col("purchased_at").isNotNull()))

upsert(orders, "orders", ["order_id"], partition_sql="month(purchased_at)")

# ---------- order items ----------
items = (bronze("order_items")
  .select(
      F.col("order_id").cast("string"),
      F.col("order_item_id").cast("int"),
      F.col("product_id").cast("string"),
      F.col("seller_id").cast("string"),
      F.to_timestamp("shipping_limit_date").alias("shipping_limit_at"),
      F.col("price").cast("decimal(12,2)"),
      F.col("freight_value").cast("decimal(12,2)"))
  .withColumn("item_total", F.col("price") + F.col("freight_value"))
  .withColumn("freight_pct",
      F.when(F.col("price") > 0, F.col("freight_value") / F.col("price")))
  .filter(F.col("price") >= 0)
  .dropDuplicates(["order_id", "order_item_id"]))
upsert(items, "order_items", ["order_id", "order_item_id"])

# ---------- payments & reviews ----------
payments = (bronze("order_payments")
  .select(
      F.col("order_id").cast("string"),
      F.col("payment_sequential").cast("int"),
      F.lower(F.col("payment_type")).alias("payment_type"),
      F.col("payment_installments").cast("int"),
      F.col("payment_value").cast("decimal(12,2)"))
  .filter(F.col("payment_value") >= 0)
  .dropDuplicates(["order_id", "payment_sequential"]))
upsert(payments, "order_payments", ["order_id", "payment_sequential"])

reviews = (bronze("order_reviews")
  .select(
      F.col("review_id").cast("string"),
      F.col("order_id").cast("string"),
      F.col("review_score").cast("int"),
      F.to_timestamp("review_creation_date").alias("reviewed_at"),
      # PII-ish free text: keep it separate and flag it for Lake Formation column security
      F.col("review_comment_message").alias("review_text"))
  .filter(F.col("review_score").between(1, 5))
  .dropDuplicates(["review_id", "order_id"]))
upsert(reviews, "order_reviews", ["review_id", "order_id"])

# ---------- Iceberg maintenance: compaction and snapshot expiry ----------
for t in ["orders", "order_items", "customers", "products", "sellers",
          "order_payments", "order_reviews"]:
    spark.sql(f"CALL glue_catalog.system.rewrite_data_files("
              f"table => 'nilecart_silver.{t}', "
              f"options => map('min-input-files','5','target-file-size-bytes','134217728'))")
    spark.sql(f"CALL glue_catalog.system.expire_snapshots("
              f"table => 'nilecart_silver.{t}', older_than => TIMESTAMP '2026-01-01 00:00:00')")

job.commit()
```

**Deploy it with the Iceberg flag** — this is the parameter people forget:
```bash
aws s3 cp src/glue/02_bronze_to_silver.py s3://$BUCKET/scripts/
aws glue create-job --name ${PROJECT}-bronze-to-silver \
  --role $GLUE_ROLE --glue-version 5.0 \
  --number-of-workers 2 --worker-type G.1X --timeout 30 \
  --command "Name=glueetl,ScriptLocation=s3://$BUCKET/scripts/02_bronze_to_silver.py,PythonVersion=3" \
  --default-arguments "{
    \"--BUCKET\":\"$BUCKET\",
    \"--datalake-formats\":\"iceberg\",
    \"--enable-metrics\":\"true\",
    \"--enable-spark-ui\":\"true\",
    \"--spark-event-logs-path\":\"s3://$BUCKET/sparkui/\",
    \"--enable-continuous-cloudwatch-log\":\"true\",
    \"--job-bookmark-option\":\"job-bookmark-enable\"
  }"
```

### 4.3 Prove Iceberg actually works

Run these in Athena. **This section is your best blog post.**

```sql
-- 1) ACID UPDATE on S3 — impossible with a plain Hive/Parquet table
UPDATE nilecart_silver.orders
SET order_status = 'delivered'
WHERE order_id = '<pick one that is shipped>';

-- 2) ACID DELETE — the GDPR right-to-be-forgotten scenario
DELETE FROM nilecart_silver.customers
WHERE customer_id = '<pick one>';

-- 3) Time travel: the row is still there in the previous snapshot
SELECT * FROM nilecart_silver.customers
FOR TIMESTAMP AS OF (current_timestamp - interval '10' minute)
WHERE customer_id = '<the same one>';

-- 4) Look at the metadata Iceberg maintains for you
SELECT * FROM "nilecart_silver"."orders$snapshots" ORDER BY committed_at DESC;
SELECT * FROM "nilecart_silver"."orders$history";
SELECT file_path, record_count, file_size_in_bytes
FROM "nilecart_silver"."orders$files" LIMIT 20;
SELECT * FROM "nilecart_silver"."orders$partitions";

-- 5) Schema evolution that doesn't break anything
ALTER TABLE nilecart_silver.orders ADD COLUMNS (delivery_rating double);
ALTER TABLE nilecart_silver.orders CHANGE COLUMN sla_days sla_days_promised int;
SELECT * FROM nilecart_silver.orders LIMIT 5;   -- old files still read correctly

-- 6) Hidden partitioning: no dt= gymnastics, and it still prunes
SELECT count(*) FROM nilecart_silver.orders
WHERE purchased_at >= TIMESTAMP '2018-01-01 00:00:00'
  AND purchased_at <  TIMESTAMP '2018-02-01 00:00:00';
-- compare "Data scanned" in the query stats against a full-table count
```

Screenshot the "Data scanned" figure for a partitioned vs non-partitioned query. That number *is* the business case for partitioning, in one image.

**Also go look at the files in S3:**
```bash
aws s3 ls s3://$BUCKET/silver/nilecart_silver.db/orders/metadata/ --human-readable
aws s3 cp s3://$BUCKET/silver/nilecart_silver.db/orders/metadata/<latest>.metadata.json - | jq '.schemas, .snapshots[-1]'
```
Reading that JSON is the moment Iceberg stops being a black box.

---

<a name="phase-5"></a>
## Phase 5 — Data quality with Deequ

**The failure this prevents:** a pipeline that "succeeds" while producing wrong numbers, discovered three weeks later by a VP looking at a dashboard.

`src/glue/03_data_quality.py`:
```python
import sys, json, boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pydeequ.checks import Check, CheckLevel
from pydeequ.verification import VerificationSuite, VerificationResult
from pydeequ.analyzers import AnalysisRunner, AnalyzerContext, Size, Completeness, Mean, ApproxCountDistinct

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
sc = SparkContext(); glueContext = GlueContext(sc); spark = glueContext.spark_session
# ... same Iceberg config as Phase 4 ...
job = Job(glueContext); job.init(args["JOB_NAME"], args)

orders = spark.table("glue_catalog.nilecart_silver.orders")
items  = spark.table("glue_catalog.nilecart_silver.order_items")

order_checks = (Check(spark, CheckLevel.Error, "silver.orders")
    .hasSize(lambda s: s > 90_000,                       "at least 90k orders")
    .isComplete("order_id")
    .isUnique("order_id")
    .isComplete("customer_id")
    .isComplete("purchased_at")
    .isContainedIn("order_status",
        ["delivered","shipped","canceled","invoiced","processing",
         "unavailable","created","approved"])
    .isNonNegative("delivery_days")
    .hasCompleteness("delivered_at", lambda c: c > 0.95,  ">95% of orders have a delivery date")
    .hasMax("delivery_days", lambda x: x < 250,           "no absurd delivery times")
    .satisfies("delivered_at IS NULL OR delivered_at >= purchased_at",
               "delivery never precedes purchase", lambda r: r >= 0.999))

item_checks = (Check(spark, CheckLevel.Error, "silver.order_items")
    .isComplete("order_id").isComplete("product_id").isComplete("seller_id")
    .isNonNegative("price").isNonNegative("freight_value")
    .hasMin("price", lambda x: x >= 0)
    .hasMean("price", lambda m: 50 < m < 200,             "average price in a plausible band"))

warn_checks = (Check(spark, CheckLevel.Warning, "silver.orders warnings")
    .hasCompleteness("approved_at", lambda c: c > 0.99)
    .hasApproxCountDistinct("customer_id", lambda d: d > 90_000))

result = (VerificationSuite(spark).onData(orders)
          .addCheck(order_checks).addCheck(warn_checks).run())
result_items = VerificationSuite(spark).onData(items).addCheck(item_checks).run()

df_r = VerificationResult.checkResultsAsDataFrame(spark, result) \
        .unionByName(VerificationResult.checkResultsAsDataFrame(spark, result_items))
df_r.show(50, truncate=False)

# persist the results so you can trend quality over time
(df_r.write.mode("append")
   .parquet(f"s3://{args['BUCKET']}/quality/orders/run_date={boto3.client('sts')  and __import__('datetime').date.today()}/"))

# --- profiling: discover what the rules SHOULD be ---
profile = (AnalysisRunner(spark).onData(orders)
    .addAnalyzer(Size())
    .addAnalyzer(Completeness("delivered_at"))
    .addAnalyzer(Mean("delivery_days"))
    .addAnalyzer(ApproxCountDistinct("customer_id"))
    .run())
AnalyzerContext.successMetricsAsDataFrame(spark, profile).show(truncate=False)

failures = df_r.filter("constraint_status = 'Failure'").collect()
hard_failures = [f for f in failures if f["check_level"] == "Error"]

if hard_failures:
    msg = "\n".join([f"{f['check']}: {f['constraint']} -> {f['constraint_message']}"
                     for f in hard_failures])
    boto3.client("sns").publish(
        TopicArn=f"arn:aws:sns:us-east-1:{boto3.client('sts').get_caller_identity()['Account']}:nilecart-alerts",
        Subject="NileCart DATA QUALITY FAILURE",
        Message=msg)
    raise Exception(f"Data quality gate FAILED:\n{msg}")   # Step Functions catches this

print("✓ All Error-level data quality checks passed")
job.commit()
```

Deploy with the extra dependencies:
```bash
aws glue create-job --name ${PROJECT}-data-quality \
  --role $GLUE_ROLE --glue-version 5.0 --number-of-workers 2 --worker-type G.1X --timeout 20 \
  --command "Name=glueetl,ScriptLocation=s3://$BUCKET/scripts/03_data_quality.py,PythonVersion=3" \
  --default-arguments "{
    \"--BUCKET\":\"$BUCKET\",
    \"--datalake-formats\":\"iceberg\",
    \"--additional-python-modules\":\"pydeequ==1.4.0\",
    \"--extra-jars\":\"s3://$BUCKET/jars/deequ-2.0.7-spark-3.5.jar\"
  }"
```
(Download the Deequ jar from Maven Central and upload it to `s3://$BUCKET/jars/` first.)

**Then deliberately break it.** Insert a row with a negative price and re-run. Watch the job fail, the SNS email arrive, and — in Phase 7 — Step Functions stop the pipeline before gold gets built. **That screenshot sequence is the most compelling thing in your whole portfolio**, because it shows you think about failure, which is what separates a data engineer from someone who has written a Spark job.

**The managed alternative** (build both, compare them in your blog): AWS Glue Data Quality with the same rules in DQDL, attached as a transform in the silver job. Fewer lines, less control, no anomaly-detection history.

---

<a name="phase-6"></a>
## Phase 6 — Silver → Gold

Gold is modelled for consumption: a **star schema** plus pre-aggregated business marts.

`src/glue/04_silver_to_gold.py` (core logic — same Iceberg config header):
```python
spark.sql("""
CREATE TABLE IF NOT EXISTS glue_catalog.nilecart_gold.dim_customer (
  customer_key   string,
  customer_id    string,
  customer_city  string,
  customer_state string,
  region         string
) USING iceberg
""")

spark.sql("""
INSERT OVERWRITE glue_catalog.nilecart_gold.dim_customer
SELECT customer_unique_id AS customer_key, customer_id, customer_city, customer_state,
       CASE
         WHEN customer_state IN ('SP','RJ','MG','ES')                THEN 'Southeast'
         WHEN customer_state IN ('RS','SC','PR')                     THEN 'South'
         WHEN customer_state IN ('BA','PE','CE','MA','PB','RN','AL','PI','SE') THEN 'Northeast'
         WHEN customer_state IN ('GO','MT','MS','DF')                THEN 'Central-West'
         ELSE 'North'
       END AS region
FROM glue_catalog.nilecart_silver.customers
""")

# The grain statement is the most important comment in any fact table.
# GRAIN: one row per order line item.
spark.sql("""
CREATE TABLE IF NOT EXISTS glue_catalog.nilecart_gold.fact_order_items (
  order_id        string,
  order_item_id   int,
  customer_key    string,
  product_id      string,
  seller_id       string,
  purchase_date   date,
  purchased_at    timestamp,
  order_status    string,
  price           decimal(12,2),
  freight_value   decimal(12,2),
  item_total      decimal(12,2),
  delivery_days   int,
  is_late         boolean,
  days_late       int,
  review_score    int
) USING iceberg
PARTITIONED BY (months(purchased_at))
TBLPROPERTIES ('write.parquet.compression-codec'='snappy',
               'write.target-file-size-bytes'='134217728')
""")

spark.sql("""
INSERT OVERWRITE glue_catalog.nilecart_gold.fact_order_items
SELECT i.order_id, i.order_item_id, c.customer_unique_id AS customer_key,
       i.product_id, i.seller_id,
       o.purchase_date, o.purchased_at, o.order_status,
       i.price, i.freight_value, i.item_total,
       o.delivery_days, o.is_late, o.days_late,
       r.review_score
FROM glue_catalog.nilecart_silver.order_items i
JOIN glue_catalog.nilecart_silver.orders    o USING (order_id)
JOIN glue_catalog.nilecart_silver.customers c ON o.customer_id = c.customer_id
LEFT JOIN (SELECT order_id, max(review_score) AS review_score
           FROM glue_catalog.nilecart_silver.order_reviews GROUP BY order_id) r
  ON i.order_id = r.order_id
""")

# --- business marts ---
spark.sql("""
CREATE OR REPLACE TABLE glue_catalog.nilecart_gold.mart_seller_performance USING iceberg AS
SELECT s.seller_id, s.seller_state,
       count(DISTINCT f.order_id)                        AS orders,
       count(*)                                          AS items_sold,
       round(sum(f.item_total), 2)                       AS gmv,
       round(avg(f.delivery_days), 1)                    AS avg_delivery_days,
       round(100.0 * avg(CASE WHEN f.is_late THEN 1.0 ELSE 0.0 END), 2) AS late_pct,
       round(avg(f.review_score), 2)                     AS avg_review,
       round(avg(f.freight_value / nullif(f.price,0)), 3) AS avg_freight_ratio
FROM glue_catalog.nilecart_gold.fact_order_items f
JOIN glue_catalog.nilecart_silver.sellers s USING (seller_id)
WHERE f.order_status = 'delivered'
GROUP BY 1,2
HAVING count(DISTINCT f.order_id) >= 10
""")

spark.sql("""
CREATE OR REPLACE TABLE glue_catalog.nilecart_gold.mart_daily_revenue USING iceberg
PARTITIONED BY (months(purchase_ts)) AS
SELECT f.purchase_date,
       CAST(f.purchase_date AS timestamp) AS purchase_ts,
       d.region, d.customer_state,
       count(DISTINCT f.order_id) AS orders,
       count(DISTINCT f.customer_key) AS customers,
       round(sum(f.price), 2)   AS product_revenue,
       round(sum(f.freight_value), 2) AS freight_revenue,
       round(sum(f.item_total), 2)    AS total_revenue,
       round(sum(f.item_total) / nullif(count(DISTINCT f.order_id),0), 2) AS avg_order_value
FROM glue_catalog.nilecart_gold.fact_order_items f
JOIN glue_catalog.nilecart_gold.dim_customer d USING (customer_key)
GROUP BY 1,2,3,4
""")
```

**Design points to write about:**
- **Grain.** State it explicitly for every fact table. Most broken warehouses are broken because someone joined two facts at different grains and double-counted revenue.
- **Star schema over 3NF.** OLAP denormalises deliberately — fewer joins, better compression, faster scans. The opposite choice from Phase 2's OLTP schema, for good reasons. Contrasting the two schemas side by side is a strong blog section.
- **`INSERT OVERWRITE` vs `MERGE`.** Full refresh is simpler and fine at this scale; incremental `MERGE` is what you'd need at 100× the volume. Mention both and say why you chose one.

---

<a name="phase-7"></a>
## Phase 7 — Orchestration

`infra/03-orchestration.yaml` — Step Functions state machine + EventBridge daily schedule:
```yaml
AWSTemplateFormatVersion: '2010-09-09'
Parameters:
  ProjectName: { Type: String, Default: nilecart }

Resources:
  Pipeline:
    Type: AWS::StepFunctions::StateMachine
    Properties:
      StateMachineName: !Sub '${ProjectName}-daily-pipeline'
      RoleArn: !ImportValue { 'Fn::Sub': '${ProjectName}-sfn-role-arn' }
      StateMachineType: STANDARD
      DefinitionString: !Sub |
        {
          "Comment": "NileCart daily batch pipeline",
          "StartAt": "ExtractToBronze",
          "States": {
            "ExtractToBronze": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {
                "JobName": "${ProjectName}-rds-to-bronze",
                "Arguments": {"--INGEST_DATE.$": "$.ingest_date"}
              },
              "Retry": [{
                "ErrorEquals": ["Glue.AWSGlueException", "States.TaskFailed"],
                "IntervalSeconds": 60, "MaxAttempts": 2, "BackoffRate": 2.0
              }],
              "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.error",
                         "Next": "NotifyFailure"}],
              "ResultPath": "$.bronze",
              "Next": "BronzeToSilver"
            },
            "BronzeToSilver": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {
                "JobName": "${ProjectName}-bronze-to-silver",
                "Arguments": {"--INGEST_DATE.$": "$.ingest_date"}
              },
              "Retry": [{"ErrorEquals": ["States.TaskFailed"],
                         "IntervalSeconds": 60, "MaxAttempts": 2, "BackoffRate": 2.0}],
              "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.error",
                         "Next": "NotifyFailure"}],
              "ResultPath": "$.silver",
              "Next": "DataQualityGate"
            },
            "DataQualityGate": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {"JobName": "${ProjectName}-data-quality"},
              "Catch": [{
                "ErrorEquals": ["States.ALL"],
                "ResultPath": "$.error",
                "Next": "NotifyQualityFailure"
              }],
              "ResultPath": "$.dq",
              "Next": "BuildGold"
            },
            "BuildGold": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {"JobName": "${ProjectName}-silver-to-gold"},
              "Catch": [{"ErrorEquals": ["States.ALL"], "ResultPath": "$.error",
                         "Next": "NotifyFailure"}],
              "ResultPath": "$.gold",
              "Next": "NotifySuccess"
            },
            "NotifySuccess": {
              "Type": "Task",
              "Resource": "arn:aws:states:::sns:publish",
              "Parameters": {
                "TopicArn": "arn:aws:sns:${AWS::Region}:${AWS::AccountId}:${ProjectName}-alerts",
                "Subject": "NileCart pipeline succeeded",
                "Message.$": "States.Format('Pipeline completed for {}', $.ingest_date)"
              },
              "End": true
            },
            "NotifyQualityFailure": {
              "Type": "Task",
              "Resource": "arn:aws:states:::sns:publish",
              "Parameters": {
                "TopicArn": "arn:aws:sns:${AWS::Region}:${AWS::AccountId}:${ProjectName}-alerts",
                "Subject": "NileCart DATA QUALITY GATE FAILED - gold NOT rebuilt",
                "Message.$": "States.JsonToString($.error)"
              },
              "Next": "Fail"
            },
            "NotifyFailure": {
              "Type": "Task",
              "Resource": "arn:aws:states:::sns:publish",
              "Parameters": {
                "TopicArn": "arn:aws:sns:${AWS::Region}:${AWS::AccountId}:${ProjectName}-alerts",
                "Subject": "NileCart pipeline FAILED",
                "Message.$": "States.JsonToString($.error)"
              },
              "Next": "Fail"
            },
            "Fail": {"Type": "Fail", "Error": "PipelineFailed"}
          }
        }

  DailyScheduleRole:
    Type: AWS::IAM::Role
    Properties:
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal: { Service: events.amazonaws.com }
            Action: sts:AssumeRole
      Policies:
        - PolicyName: StartPipeline
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action: states:StartExecution
                Resource: !Ref Pipeline

  DailyRule:
    Type: AWS::Events::Rule
    Properties:
      Name: !Sub '${ProjectName}-daily-0200-utc'
      ScheduleExpression: 'cron(0 2 * * ? *)'
      State: DISABLED           # <-- keep DISABLED while learning; enable only to demo
      Targets:
        - Id: Pipeline
          Arn: !Ref Pipeline
          RoleArn: !GetAtt DailyScheduleRole.Arn
          Input: '{"ingest_date": "2026-08-15"}'
```

**`State: DISABLED` matters.** A daily schedule you forget about will run Glue jobs every night for weeks. Enable it, watch one run, disable it again, and keep the screenshot.

Run it manually:
```bash
aws stepfunctions start-execution \
  --state-machine-arn arn:aws:states:$AWS_REGION:$ACCT:stateMachine:${PROJECT}-daily-pipeline \
  --input '{"ingest_date":"2026-08-15"}'
```

**Then go to the Step Functions console and open the graph view.** Watch each state go green. Then break the data-quality job on purpose and watch the graph go red at exactly the right node and skip `BuildGold`. Screenshot both. This single image communicates "I build pipelines that fail safely" better than a paragraph ever will.

---

<a name="phase-8"></a>
## Phase 8 — Governance with Lake Formation

**Scenario:** analysts need order and revenue data, but must not see customer email/zip or free-text review comments. Regional analysts should see only their own region.

```bash
# 1) Make yourself a Lake Formation admin
aws lakeformation put-data-lake-settings --data-lake-settings "{
  \"DataLakeAdmins\":[{\"DataLakePrincipalIdentifier\":\"arn:aws:iam::$ACCT:user/mukthar-admin\"}],
  \"CreateDatabaseDefaultPermissions\":[],
  \"CreateTableDefaultPermissions\":[]
}"
# Empty default permissions = revoke IAMAllowedPrincipals. THIS is the step everyone misses.
# Until you do it, Lake Formation grants do nothing and you'll think it's broken.

# 2) Register the S3 location
aws lakeformation register-resource \
  --resource-arn arn:aws:s3:::$BUCKET --use-service-linked-role

# 3) Column-level: analyst can see orders but NOT the review text
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::$ACCT:role/${PROJECT}-analyst-role \
  --resource "{\"TableWithColumns\":{
      \"DatabaseName\":\"${PROJECT}_silver\",\"Name\":\"order_reviews\",
      \"ExcludedColumnNames\":[\"review_text\"]}}" \
  --permissions SELECT

# 4) Row-level: a São Paulo analyst sees only SP customers
aws lakeformation create-data-cells-filter --table-data "{
  \"TableCatalogId\":\"$ACCT\",
  \"DatabaseName\":\"${PROJECT}_gold\",
  \"TableName\":\"dim_customer\",
  \"Name\":\"sp-only\",
  \"RowFilter\":{\"FilterExpression\":\"customer_state = 'SP'\"},
  \"ColumnWildcard\":{\"ExcludedColumnNames\":[]}}"

aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=arn:aws:iam::$ACCT:role/${PROJECT}-analyst-role \
  --resource "{\"DataCellsFilter\":{\"TableCatalogId\":\"$ACCT\",
      \"DatabaseName\":\"${PROJECT}_gold\",\"TableName\":\"dim_customer\",\"Name\":\"sp-only\"}}" \
  --permissions SELECT

# 5) LF-Tags: the way you'd actually do this at scale
aws lakeformation create-lf-tag --tag-key Sensitivity --tag-values Public Internal PII
aws lakeformation add-lf-tags-to-resource \
  --resource "{\"TableWithColumns\":{\"DatabaseName\":\"${PROJECT}_silver\",
      \"Name\":\"customers\",\"ColumnNames\":[\"customer_zip\"]}}" \
  --lf-tags TagKey=Sensitivity,TagValues=PII
```

**Prove it works** — this is the whole point:
```bash
# assume the analyst role
CREDS=$(aws sts assume-role \
  --role-arn arn:aws:iam::$ACCT:role/${PROJECT}-analyst-role \
  --role-session-name test --query Credentials --output json)
export AWS_ACCESS_KEY_ID=$(echo $CREDS | jq -r .AccessKeyId)
export AWS_SECRET_ACCESS_KEY=$(echo $CREDS | jq -r .SecretAccessKey)
export AWS_SESSION_TOKEN=$(echo $CREDS | jq -r .SessionToken)

# in Athena as the analyst: review_text is gone from the schema entirely
# and dim_customer returns only SP rows
```
Screenshot the same query run as admin (all columns, all states) and as analyst (filtered). **Side-by-side, that's your governance blog post.**

---

<a name="phase-9"></a>
## Phase 9 — Serving layer

### 9.1 Athena — the ad-hoc/BI-over-lake path

```sql
-- Monthly revenue and growth
WITH m AS (
  SELECT date_trunc('month', purchase_date) AS mth,
         sum(total_revenue) AS revenue,
         sum(orders)        AS orders
  FROM nilecart_gold.mart_daily_revenue
  GROUP BY 1
)
SELECT mth, revenue, orders,
       round(100.0 * (revenue - lag(revenue) OVER (ORDER BY mth))
             / nullif(lag(revenue) OVER (ORDER BY mth), 0), 1) AS mom_growth_pct
FROM m ORDER BY mth;

-- Sellers breaching the delivery SLA (the original business question)
SELECT seller_id, seller_state, orders, gmv, avg_delivery_days, late_pct, avg_review
FROM nilecart_gold.mart_seller_performance
WHERE late_pct > 15 AND orders >= 50
ORDER BY gmv DESC
LIMIT 25;

-- Does late delivery actually hurt reviews? (a real analysis, not a toy query)
SELECT
  CASE WHEN days_late <= 0 THEN 'on time'
       WHEN days_late <= 3 THEN '1-3 days late'
       WHEN days_late <= 7 THEN '4-7 days late'
       ELSE '8+ days late' END AS lateness,
  count(*) AS orders,
  round(avg(review_score), 2) AS avg_review,
  round(100.0 * avg(CASE WHEN review_score <= 2 THEN 1.0 ELSE 0.0 END), 1) AS pct_1_2_star
FROM nilecart_gold.fact_order_items
WHERE review_score IS NOT NULL AND order_status = 'delivered'
GROUP BY 1 ORDER BY 3 DESC;
```

That last query produces a genuine, quotable finding. **Lead your blog post with the finding, not with the architecture.** "Orders delivered more than a week late get 2.3× more 1-star reviews — here's the pipeline I built to find that out" is a post people read.

### 9.2 Redshift Serverless — the high-concurrency path

```bash
aws redshift-serverless create-namespace \
  --namespace-name ${PROJECT}-ns --admin-username admin --manage-admin-password \
  --iam-roles arn:aws:iam::$ACCT:role/${PROJECT}-redshift-role \
  --default-iam-role-arn arn:aws:iam::$ACCT:role/${PROJECT}-redshift-role

aws redshift-serverless create-workgroup \
  --workgroup-name ${PROJECT}-wg --namespace-name ${PROJECT}-ns \
  --base-capacity 8 --publicly-accessible
```

In the Redshift query editor:
```sql
-- Option A: Spectrum — query the lake in place, no loading
CREATE EXTERNAL SCHEMA spectrum_gold
FROM DATA CATALOG DATABASE 'nilecart_gold'
IAM_ROLE 'arn:aws:iam::<acct>:role/nilecart-redshift-role';

SELECT region, sum(total_revenue) FROM spectrum_gold.mart_daily_revenue GROUP BY 1;

-- Option B: materialise into Redshift with proper dist/sort keys
CREATE TABLE fact_order_items (
  order_id      VARCHAR(50),
  order_item_id INT,
  customer_key  VARCHAR(50),
  product_id    VARCHAR(50),
  seller_id     VARCHAR(50),
  purchase_date DATE,
  order_status  VARCHAR(20),
  price         DECIMAL(12,2),
  freight_value DECIMAL(12,2),
  item_total    DECIMAL(12,2),
  delivery_days INT,
  is_late       BOOLEAN,
  review_score  SMALLINT
)
DISTSTYLE KEY DISTKEY (customer_key)   -- co-locate with dim_customer for local joins
COMPOUND SORTKEY (purchase_date, order_status);   -- zone maps skip blocks on date filters

CREATE TABLE dim_customer (
  customer_key   VARCHAR(50),
  customer_id    VARCHAR(50),
  customer_city  VARCHAR(100),
  customer_state CHAR(2),
  region         VARCHAR(20)
) DISTSTYLE ALL;    -- small dimension: copy to every node, zero shuffle on join

COPY fact_order_items
FROM 's3://<bucket>/gold/fact_order_items/'
IAM_ROLE 'arn:aws:iam::<acct>:role/nilecart-redshift-role'
FORMAT AS PARQUET;

ANALYZE fact_order_items;
```

**The experiment to run and write up:** execute the same monthly-revenue query three ways — Athena over Iceberg, Redshift Spectrum, and native Redshift with dist/sort keys. Record runtime and data scanned for each. Then create the fact table again with `DISTSTYLE EVEN` and no sort key and rerun. **The before/after numbers are your Redshift blog post**, and understanding *why* the numbers moved is exactly what Domain 2 of the exam tests.

Check what Redshift did:
```sql
SELECT * FROM SVV_TABLE_INFO WHERE "table" = 'fact_order_items';  -- skew, unsorted %, size
SELECT * FROM SVL_QUERY_SUMMARY WHERE query = <qid> ORDER BY seg, step;
```

**Delete the workgroup the same day:**
```bash
aws redshift-serverless delete-workgroup --workgroup-name ${PROJECT}-wg
aws redshift-serverless delete-namespace --namespace-name ${PROJECT}-ns
```

---

<a name="phase-10"></a>
## Phase 10 — QuickSight dashboard

1. **Sign up** for QuickSight Enterprise (30-day free trial). Choose your region.
2. Manage QuickSight → **Security & permissions** → grant access to your S3 bucket and Athena.
3. **New dataset** → Athena → workgroup `nilecart-wg` → `nilecart_gold.mart_daily_revenue`.
4. Choose **Import to SPICE** (not Direct Query). Understand why: your gold mart is small and refreshed daily, so SPICE gives instant dashboards and stops every filter click from costing an Athena scan. Set a daily refresh.
5. Build these visuals:
   - KPI tiles: total GMV, orders, average order value, on-time delivery %.
   - Line chart: monthly revenue with a trend line.
   - Filled map of Brazil: revenue by state (`customer_state` as a geospatial field).
   - Bar chart: top 15 categories by GMV.
   - Scatter: seller `late_pct` (x) vs `avg_review` (y), bubble size = GMV. **This one tells the story.**
   - Table: sellers breaching SLA, conditionally formatted red.
6. Add a **date-range parameter** and a **region control** so it's interactive.
7. Try **ML Insights** → anomaly detection on daily revenue and a forecast.
8. Publish as a dashboard, take a full screenshot.

**Teardown:** Manage QuickSight → Account settings → **unsubscribe**. An idle QuickSight subscription bills monthly.

---

<a name="phase-11"></a>
## Phase 11 — Observability

`infra/04-monitoring.yaml` (key resources):
```yaml
  GlueFailureAlarm:
    Type: AWS::CloudWatch::Alarm
    Properties:
      AlarmName: !Sub '${ProjectName}-glue-job-failures'
      MetricName: glue.driver.aggregate.numFailedTasks
      Namespace: Glue
      Statistic: Sum
      Period: 300
      EvaluationPeriods: 1
      Threshold: 1
      ComparisonOperator: GreaterThanOrEqualToThreshold
      TreatMissingData: notBreaching
      AlarmActions: [!ImportValue { 'Fn::Sub': '${ProjectName}-alert-topic' }]

  PipelineFailureAlarm:
    Type: AWS::CloudWatch::Alarm
    Properties:
      AlarmName: !Sub '${ProjectName}-pipeline-failed'
      MetricName: ExecutionsFailed
      Namespace: AWS/States
      Dimensions:
        - Name: StateMachineArn
          Value: !Sub 'arn:aws:states:${AWS::Region}:${AWS::AccountId}:stateMachine:${ProjectName}-daily-pipeline'
      Statistic: Sum
      Period: 300
      EvaluationPeriods: 1
      Threshold: 1
      ComparisonOperator: GreaterThanOrEqualToThreshold
      TreatMissingData: notBreaching
      AlarmActions: [!ImportValue { 'Fn::Sub': '${ProjectName}-alert-topic' }]

  AthenaScanAlarm:
    Type: AWS::CloudWatch::Alarm
    Properties:
      AlarmName: !Sub '${ProjectName}-athena-heavy-scan'
      MetricName: ProcessedBytes
      Namespace: AWS/Athena
      Dimensions: [{ Name: WorkGroup, Value: !Sub '${ProjectName}-wg' }]
      Statistic: Sum
      Period: 3600
      EvaluationPeriods: 1
      Threshold: 10737418240        # 10 GB in an hour = something is wrong
      ComparisonOperator: GreaterThanThreshold
      TreatMissingData: notBreaching
      AlarmActions: [!ImportValue { 'Fn::Sub': '${ProjectName}-alert-topic' }]

  LogRetention:
    Type: AWS::Logs::LogGroup
    Properties:
      LogGroupName: /aws-glue/jobs/output
      RetentionInDays: 14          # default is "never expire" — a slow, silent bill
```

Useful Logs Insights queries to save:
```
fields @timestamp, @message
| filter @message like /ERROR|Exception|Failed/
| sort @timestamp desc | limit 50
```
```
fields @timestamp, @message
| parse @message /Data quality gate (?<status>\w+)/
| stats count() by status, bin(1d)
```

Build a CloudWatch dashboard with: pipeline success/failure, Glue job duration trend, Athena bytes scanned, S3 bucket size by prefix, and the data-quality pass rate. Screenshot it.

---

<a name="phase-12"></a>
## Phase 12 — Teardown

`teardown.sh`:
```bash
#!/usr/bin/env bash
set -euo pipefail
source env.sh

echo "==> Redshift Serverless"
aws redshift-serverless delete-workgroup --workgroup-name ${PROJECT}-wg 2>/dev/null || true
sleep 60
aws redshift-serverless delete-namespace --namespace-name ${PROJECT}-ns 2>/dev/null || true

echo "==> RDS"
aws rds delete-db-instance --db-instance-identifier ${PROJECT}-oltp \
  --skip-final-snapshot --delete-automated-backups 2>/dev/null || true

echo "==> DMS (if created)"
aws dms describe-replication-instances \
  --query "ReplicationInstances[?ReplicationInstanceIdentifier=='${PROJECT}-dms'].ReplicationInstanceArn" \
  --output text | xargs -r -n1 aws dms delete-replication-instance --replication-instance-arn

echo "==> Glue jobs"
for j in rds-to-bronze bronze-to-silver data-quality silver-to-gold; do
  aws glue delete-job --job-name ${PROJECT}-$j 2>/dev/null || true
done
aws glue delete-connection --connection-name ${PROJECT}-rds-conn 2>/dev/null || true

echo "==> CloudFormation stacks (reverse order)"
for s in monitoring orchestration iam storage network; do
  aws cloudformation delete-stack --stack-name ${PROJECT}-$s
  aws cloudformation wait stack-delete-complete --stack-name ${PROJECT}-$s 2>/dev/null || true
  echo "    deleted ${PROJECT}-$s"
done

echo "==> S3 (versioned bucket needs all versions removed)"
aws s3api delete-objects --bucket $BUCKET --delete "$(aws s3api list-object-versions \
  --bucket $BUCKET --output json \
  --query '{Objects: Versions[].{Key:Key,VersionId:VersionId}}')" 2>/dev/null || true
aws s3api delete-objects --bucket $BUCKET --delete "$(aws s3api list-object-versions \
  --bucket $BUCKET --output json \
  --query '{Objects: DeleteMarkers[].{Key:Key,VersionId:VersionId}}')" 2>/dev/null || true
aws s3 rb s3://$BUCKET --force 2>/dev/null || true

echo "==> Reminder: unsubscribe from QuickSight manually in the console."
echo "==> Verify: aws ce get-cost-and-usage tomorrow, and check the Billing console."
echo "Done."
```

```bash
chmod +x teardown.sh && ./teardown.sh
```

**Then verify.** Go to Billing → Cost Explorer the next day and confirm the daily cost dropped to near zero. Make this a habit after every project.

---

<a name="exam-map"></a>
## Exam concepts you just practised

| Domain | What this project covered |
|---|---|
| **1. Ingestion & Transformation (34%)** | Glue JDBC extraction, parallel reads, job bookmarks, DMS full-load+CDC, PySpark transforms, DynamicFrame vs DataFrame, Step Functions orchestration with `.sync`, retry/catch, EventBridge scheduling, idempotency via MERGE |
| **2. Data Store Management (26%)** | S3 storage classes and lifecycle, bronze/silver/gold, Iceberg ACID/schema evolution/time travel/compaction, partitioning strategy and pruning, Glue Data Catalog, Redshift dist keys/sort keys/Spectrum/COPY, OLTP vs OLAP schema design, indexing in Postgres |
| **3. Data Operations & Support (22%)** | Deequ constraints/profiling, CloudWatch metrics/alarms/Logs Insights, SNS alerting, Athena workgroups and scan limits, cost optimisation, failure debugging (the Glue-in-VPC scenario) |
| **4. Data Security & Governance (18%)** | IAM least-privilege roles and trust policies, KMS CMK with bucket keys, Secrets Manager managed passwords, VPC private subnets, security-group referencing, S3 gateway endpoint, Lake Formation column/row-level security, LF-Tags, S3 Block Public Access |

---

<a name="extensions"></a>
## Extensions, if you want to go further

1. **Slowly Changing Dimensions Type 2** on `dim_customer` using Iceberg `MERGE` with `valid_from`/`valid_to`/`is_current`. This is the classic warehouse interview question and Iceberg makes it clean.
2. **dbt-athena or dbt-glue** for the silver→gold layer — tests, docs, lineage, and a very marketable skill.
3. **Terraform version** of the whole stack, side by side with CloudFormation.
4. **CI/CD:** GitHub Actions running `cfn-lint`, `pytest` on the transform logic, then `cloudformation deploy` on merge.
5. **Unit tests for the Spark logic** with `pytest` + a local SparkSession — very few portfolio projects have these, and it's an instant differentiator.
6. **Zero-ETL:** switch RDS to Aurora Postgres and set up zero-ETL to Redshift, then compare it to the pipeline you hand-built. That comparison is an excellent blog post and a direct exam topic.
