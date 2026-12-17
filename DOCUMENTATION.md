# StyleLane Inventory Management Cloud Application — Project Documentation

## 1. Project Overview & Problem Statement

**StyleLane** is a cloud-native retail inventory management and multi-store operations platform built with a **Python Flask** backend and a responsive **HTML/CSS/JavaScript** presentation layer. It centralizes real-time stock visibility across retail stores, automates restock notifications through **Amazon SNS**, persists operational data in **Amazon DynamoDB**, enforces least-privilege cloud security with **AWS IAM**, and is deployment-ready for **Amazon EC2**.

### Problems Addressed
Traditional retail inventory systems frequently suffer from:
1. **Delayed Restock Alerts**: Manual spreadsheet checks cause popular SKUs to run out of stock before store managers notice.
2. **Poor Multi-Store Visibility**: Store managers and administrators lack a unified, real-time view of inventory across flagship locations.
3. **Fragmented Vendor Coordination**: Restock requests, carrier tracking numbers, and shipment receipts are often tracked in disconnected emails.
4. **Insecure Role Administration**: Shared logins expose sensitive pricing, user management, and vendor dispatch actions.

### StyleLane Solution
- **Role-Based Dashboards** for **Customers**, **Administrators**, **Store Managers**, and **Vendors**.
- **Automated Amazon SNS Alerts** published immediately whenever an order or manual stock audit drops a SKU at or below its `reorder_threshold`.
- **Zara US Sample Dataset** pre-loaded across four flagship US locations (New York Fifth Avenue, Beverly Hills Rodeo Drive, Chicago Michigan Avenue, and Miami Beach Lincoln Road) to demonstrate multi-store scalability and analytics reporting.
- **Dual-Mode Architecture**: Runs immediately out-of-the-box in **Local Demo Mode** (in-memory Zara US dataset) and switches seamlessly to **AWS Live Mode** (`USE_AWS=true`) with zero code changes.

---

## 2. Architecture & Folder Structure

### Cloud Architecture Diagram

```text
+-----------------------------------------------------------------------+
|                       Client Browser (Responsive UI)                  |
|      Customer | Store Manager | Vendor | Administrator Dashboards     |
+-----------------------------------+-----------------------------------+
                                    | HTTP / HTTPS (Port 5000 / 80)
                                    v
+-----------------------------------------------------------------------+
|                    Amazon EC2 Instance (Python Flask)                 |
|                               app.py                                  |
|  - Role-Based Access Control (RBAC) & Password Hashing (Werkzeug)     |
|  - Zara US Analytics & CSV Reporting                                  |
|  - AWS Boto3 SDK Integration                                          |
+----------+------------------------+------------------------+----------+
           |                        |                        |
           v                        v                        v
+--------------------+   +--------------------+   +---------------------+
|  Amazon DynamoDB   |   |    Amazon SNS      |   |       AWS IAM       |
|  6 NoSQL Tables    |   |  Restock & Dispatch|   | EC2 Instance Profile|
|  (PAY_PER_REQUEST) |   |  Topic Alerts      |   | & STS Verification  |
+--------------------+   +--------------------+   +---------------------+
```

*(Note: In an extended enterprise deployment, Amazon RDS MySQL, ElastiCache Redis, Amazon API Gateway, and Amazon Cognito can complement this core Flask + DynamoDB + SNS + IAM + EC2 stack.)*

### Project Folder Structure

```text
stylelane inventory/
├── app.py                        # Complete Python Flask backend + AWS Boto3 integration
├── requirements.txt              # Python dependencies (Flask, Boto3, Werkzeug, Gunicorn)
├── README.md                     # Quick-start run instructions
├── DOCUMENTATION.md              # Full architecture, DynamoDB, IAM, SNS & EC2 guide
└── templates/                    # All HTML, embedded CSS, and embedded JS (no static/ folder)
    ├── base.html                 # Master layout, responsive CSS design system, navbar
    ├── index.html                # Landing page, architecture snapshot, Zara US preview
    ├── login.html                # Role sign-in, demo credential filler, customer signup
    ├── customer_dashboard.html   # Storefront search, stock availability, order placement
    ├── manager_dashboard.html    # Stock adjustment, SNS threshold triggers, shipment receipt
    ├── vendor_dashboard.html     # Purchase order dispatch, carrier tracking, status updates
    ├── admin_dashboard.html      # User/store governance, AWS Boto3 diagnostics & SNS tester
    └── reports.html              # Zara US category velocity, store health, CSV export
```

---

## 3. DynamoDB Database Design

StyleLane uses **6 dedicated Amazon DynamoDB tables**, each designed with a single **String (`S`) Partition Key** for predictable single-item lookups (`get_item`), clean writes (`put_item`), and beginner-friendly setup in the AWS Console.

| # | Table Name | Partition Key (Type) | Purpose & Key Attributes |
|---|---|---|---|
| 1 | `StyleLane_Users` | `user_id` (`String`) | Stores Customers, Store Managers, Vendors, and Administrators (`email`, `name`, `password_hash`, `role`, `assigned_store`, `vendor_name`, `phone`, `status`, `created_at`). |
| 2 | `StyleLane_Stores` | `store_id` (`String`) | Stores Zara US retail locations (`store_name`, `city`, `state`, `address`, `manager_id`, `manager_name`, `region`, `capacity`, `status`). |
| 3 | `StyleLane_Inventory` | `inventory_id` (`String`) | Stores per-store Zara US SKU records (`sku`, `product_name`, `section`, `category`, `size`, `color`, `price_usd`, `store_id`, `store_name`, `stock_qty`, `reorder_threshold`, `vendor_id`, `sales_volume_30d`, `last_restocked`, `season`). |
| 4 | `StyleLane_Shipments` | `shipment_id` (`String`) | Tracks vendor restock orders and deliveries (`inventory_id`, `sku`, `product_name`, `store_id`, `store_name`, `vendor_id`, `vendor_name`, `quantity`, `tracking_number`, `carrier`, `status`, `eta_date`, `requested_by`, `created_at`, `updated_at`). |
| 5 | `StyleLane_Orders` | `order_id` (`String`) | Tracks customer purchases (`customer_id`, `customer_name`, `customer_email`, `inventory_id`, `sku`, `product_name`, `store_id`, `store_name`, `quantity`, `unit_price`, `total_amount`, `status`, `created_at`). |
| 6 | `StyleLane_Alerts` | `alert_id` (`String`) | Audit log of automated and manual Amazon SNS restock alerts (`inventory_id`, `sku`, `product_name`, `store_id`, `store_name`, `current_stock`, `reorder_threshold`, `severity`, `sns_message_id`, `sns_topic_arn`, `message`, `triggered_by`, `status`, `created_at`). |

### How `app.py` Connects to DynamoDB via Boto3
Inside `app.py`, `StyleLaneAWSStore` initializes `boto3.session.Session(region_name=AWS_REGION).resource("dynamodb")` and maps each domain key to its DynamoDB table:
- `store.list_items(key)` executes paginated `table.scan()` and converts DynamoDB `Decimal` numbers into Python `int`/`float`.
- `store.get_item(key, item_id)` executes `table.get_item(Key={pk_name: item_id})`.
- `store.put_item(key, item)` converts Python floats via `to_dynamo()` (`Decimal`) and calls `table.put_item(Item=...)`.
- `store.ensure_dynamodb_tables(seed_if_empty=True)` can also create missing tables programmatically and seed the Zara US dataset directly from the **Admin & AWS Console** (`Sync / Create DynamoDB Tables` button).

### Instructions to Create DynamoDB Tables Manually in AWS Console

Repeat the steps below for each of the 6 tables listed in the design table above:

1. Sign in to the **AWS Management Console** and select your target region (e.g., **US East (N. Virginia) `us-east-1`**).
2. Open **Amazon DynamoDB** from the Services menu.
3. Click **Tables** in the left sidebar, then click **Create table**.
4. Enter the **Table name** and **Partition key** exactly as shown:
   - Table 1: Name = `StyleLane_Users` | Partition key = `user_id` | Type = `String`
   - Table 2: Name = `StyleLane_Stores` | Partition key = `store_id` | Type = `String`
   - Table 3: Name = `StyleLane_Inventory` | Partition key = `inventory_id` | Type = `String`
   - Table 4: Name = `StyleLane_Shipments` | Partition key = `shipment_id` | Type = `String`
   - Table 5: Name = `StyleLane_Orders` | Partition key = `order_id` | Type = `String`
   - Table 6: Name = `StyleLane_Alerts` | Partition key = `alert_id` | Type = `String`
5. Leave **Sort key** empty.
6. Under **Table settings**, select **Customize settings** and choose **On-demand** (`PAY_PER_REQUEST`) capacity mode (ideal for unpredictable traffic and low cost).
7. Click **Create table** and wait until the table status becomes **Active**.
8. Once your app is running with `USE_AWS=true`, sign in as Admin (`admin@stylelane.io`) and click **Sync / Create DynamoDB Tables** on the Admin dashboard to populate the empty tables with the Zara US sample dataset automatically.

---

## 4. Amazon SNS Setup (Automated Restock Alerts)

1. Open **Amazon SNS** in the AWS Console (same region as DynamoDB, e.g., `us-east-1`).
2. Click **Topics** -> **Create topic**.
3. Choose **Standard** type, name it `StyleLane-Restock-Alerts`, and click **Create topic**.
4. Copy the generated **Topic ARN**, for example:
   `arn:aws:sns:us-east-1:123456789012:StyleLane-Restock-Alerts`
5. Click **Create subscription**:
   - **Protocol**: `Email` (or `SMS`)
   - **Endpoint**: Enter the Store Manager or Admin email address.
6. Open your inbox and click **Confirm subscription** in the AWS confirmation email.
7. Set the environment variable before launching `app.py`:
   ```bash
   export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:123456789012:StyleLane-Restock-Alerts"
   ```
8. Verify by clicking **Test SNS** inside the **Admin & AWS Console**.

---

## 5. AWS IAM Configuration (Least-Privilege Policy & Role)

Never hardcode AWS secret keys in `app.py`. When deploying on **Amazon EC2**, attach an **IAM Role (Instance Profile)** with permissions scoped to StyleLane resources:

### Sample Least-Privilege IAM Policy (`StyleLaneAppPolicy`)
```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "StyleLaneDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:ListTables",
        "dynamodb:CreateTable",
        "dynamodb:DescribeTable",
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Scan",
        "dynamodb:Query"
      ],
      "Resource": "arn:aws:dynamodb:*:*:table/StyleLane_*"
    },
    {
      "Sid": "StyleLaneSNSAlerts",
      "Effect": "Allow",
      "Action": [
        "sns:Publish"
      ],
      "Resource": "arn:aws:sns:*:*:StyleLane-*"
    },
    {
      "Sid": "StyleLaneIAMReadOnlyCheck",
      "Effect": "Allow",
      "Action": [
        "iam:ListAttachedRolePolicies",
        "iam:ListAttachedUserPolicies"
      ],
      "Resource": "*"
    }
  ]
}
```

### Attaching the Role in AWS Console
1. Open **IAM** -> **Policies** -> **Create policy** -> Paste the JSON above -> Name it `StyleLaneAppPolicy`.
2. Go to **Roles** -> **Create role** -> Select **AWS service** -> **EC2** -> Click **Next**.
3. Attach `StyleLaneAppPolicy` -> Name the role `StyleLane-EC2-AppRole` -> Click **Create role**.
4. Attach `StyleLane-EC2-AppRole` to your EC2 instance (Actions -> Security -> Modify IAM role).

---

## 6. Amazon EC2 Deployment Guide

1. **Launch EC2 Instance**:
   - AMI: Ubuntu 22.04 LTS or Amazon Linux 2023.
   - Instance Type: `t3.micro` or `t3.small`.
   - Security Group Inbound Rules:
     - SSH (`22`) from your IP
     - Custom TCP (`5000`) or HTTP (`80`) from `0.0.0.0/0`
   - IAM Instance Profile: `StyleLane-EC2-AppRole`.

2. **Install Dependencies on EC2**:
   ```bash
   sudo apt update && sudo apt install -y python3-pip python3-venv
   git clone <your-repo-url> stylelane
   cd stylelane
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

3. **Configure Environment Variables & Run with Gunicorn**:
   ```bash
   export USE_AWS=true
   export AWS_REGION=us-east-1
   export SNS_TOPIC_ARN="arn:aws:sns:us-east-1:123456789012:StyleLane-Restock-Alerts"
   export SECRET_KEY="replace-with-strong-random-secret"
   gunicorn --bind 0.0.0.0:5000 --workers 3 app:app
   ```

4. **Verify Health Endpoint**:
   ```bash
   curl http://localhost:5000/health
   ```
   Expected JSON response:
   ```json
   {"status": "healthy", "application": "StyleLane Inventory Cloud", "mode": "aws_live", "region": "us-east-1"}
   ```

---

## 7. Role Workflows & Demo Credentials

| Role | Email | Password | Primary Capabilities |
|---|---|---|---|
| **Administrator** | `admin@stylelane.io` | `Admin@123` | Manage users/roles, add stores, sync DynamoDB tables, test SNS, inspect IAM/EC2 status, view Zara US reports |
| **Store Manager** | `manager.nyc@stylelane.io` | `Manager@123` | Adjust store stock, add SKUs, trigger automated SNS low-stock alerts, order restocks, receive shipments |
| **Vendor** | `vendor@stylelane.io` | `Vendor@123` | View restock purchase orders, assign carrier & tracking numbers, dispatch shipments & notify stores via SNS |
| **Customer** | `customer@stylelane.io` | `Customer@123` | Browse Zara US storefront by store/section, view real-time stock, place orders (automatically triggers SNS if stock drops below threshold) |
