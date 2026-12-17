# StyleLane — Cloud Retail & Inventory Management Platform

A Python Flask + AWS Boto3 inventory management application featuring a Zara US retail dataset, role-based dashboards (Customer, Store Manager, Vendor, Administrator), automated Amazon SNS restock alerts, Amazon DynamoDB persistence, AWS IAM verification, and Amazon EC2 deployment support.

## Quick Start (Local Demo Mode)

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Run the application:
   ```bash
   python app.py
   ```
3. Open `http://127.0.0.1:5000` in your browser and click **Sign In / Demo** to test all four roles with one-click demo credential fill.

## Enable Live AWS Mode (DynamoDB + SNS + IAM + EC2)

```bash
export USE_AWS=true
export AWS_REGION=us-east-1
export SNS_TOPIC_ARN=arn:aws:sns:us-east-1:123456789012:StyleLane-Restock-Alerts
python app.py
```

See [DOCUMENTATION.md](./DOCUMENTATION.md) for the complete architecture, DynamoDB table schemas, manual AWS Console creation steps, IAM policy JSON, and EC2 deployment instructions.
