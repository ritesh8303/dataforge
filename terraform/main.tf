# main.tf
terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  # Bucket is account-specific. Pass it at init:
  #   terraform init -backend-config=backends/eu.hcl
  #   terraform init -backend-config=backends/india.hcl
  backend "s3" {
    key            = "dataforge/terraform.tfstate"
    region         = "eu-central-1"
    dynamodb_table = "dataforge-terraform-locks"
    encrypt        = true
  }
}

provider "aws" {
  region = "eu-central-1"
}

data "aws_caller_identity" "current" {}

locals {
  account_id    = data.aws_caller_identity.current.account_id
  bronze_bucket = "dataforge-bronze-dev-${local.account_id}"
  silver_bucket = "dataforge-silver-dev-${local.account_id}"
  gold_bucket   = "dataforge-gold-dev-${local.account_id}"
}

# Bronze holds raw daily pulls — safe to expire after 14 days (Silver is the system of record).
module "s3_bronze" {
  source          = "./modules/s3"
  bucket_name     = local.bronze_bucket
  expiration_days = 14
}

# Silver holds SCD Type 2 history — never lifecycle-expire it; the transformer's
# SILVER_INACTIVE_RETENTION_DAYS purge is the only retention mechanism.
module "s3_silver" {
  source      = "./modules/s3"
  bucket_name = local.silver_bucket
}

# Gold is small and overwritten in place every run — no expiry needed.
module "s3_gold" {
  source      = "./modules/s3"
  bucket_name = local.gold_bucket
}

# --- 2. PERMISSIONS & SECURITY ---
module "iam" {
  source            = "./modules/iam"
  project_name      = "dataforge"
  environment       = "dev"
  bronze_bucket_arn = module.s3_bronze.arn
  silver_bucket_arn = module.s3_silver.arn
  gold_bucket_arn   = module.s3_gold.arn
}

# BA API is fully public — the static key "jobboerse-jobsuche" is hardcoded in
# the fetcher, so no SSM parameter or credentials are needed.

# --- 3. COMPUTE LAYER ---

# Single daily pipeline run at 20:00 UTC (~22:00 CEST) to minimize Lambda + S3 costs.
# Arbeitnow Ingestor
module "ingestion_lambda" {
  source           = "./modules/lambda"
  function_name    = "dataforge-ingestor"
  handler          = "ingest_arbeitnow.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  layers           = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  memory_size      = 512
  timeout          = 300
  env_vars = {
    BRONZE_BUCKET = module.s3_bronze.bucket_id
  }
  bronze_bucket_arn = module.s3_bronze.arn
  enable_schedule   = true
  alert_email       = var.alert_email
}

# BA (Federal) Ingestor
module "ba_ingestor" {
  source           = "./modules/lambda"
  function_name    = "dataforge-ba-ingestor"
  handler          = "ingest_ba_api.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  env_vars = {
    BRONZE_BUCKET = module.s3_bronze.bucket_id
  }
  # memory/timeout raised from 512 MB / 300 s: the BA API pull needs the headroom (matches live).
  layers          = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  memory_size     = 1024
  timeout         = 900
  enable_schedule = true
  alert_email     = var.alert_email
}

# Company Careers Direct Ingestor (Greenhouse + Lever + Workable + SmartRecruiters)
module "company_ingestor" {
  source           = "./modules/lambda"
  function_name    = "dataforge-company-ingestor"
  handler          = "ingest_company_careers.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  layers           = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  memory_size      = 1024 # Higher memory for parallel thread pool
  timeout          = 600  # 10 minutes — scrapes 200+ companies in parallel
  env_vars = {
    BRONZE_BUCKET                 = module.s3_bronze.bucket_id
    COMPANY_CAREERS_CONFIG_S3_URI = var.company_careers_config_s3_uri
    COMPANY_CAREERS_CONFIG_URL    = var.company_careers_config_url
    COMPANY_CAREERS_CONFIG_MODE   = var.company_careers_config_mode
  }
  bronze_bucket_arn = module.s3_bronze.arn
  enable_schedule   = true
  enable_alerts     = true
  alert_email       = var.alert_email
}

# Berlin Startup Jobs Ingestor
module "berlin_startups_ingestor" {
  source           = "./modules/lambda"
  function_name    = "dataforge-berlin-startups-ingestor"
  handler          = "ingest_berlin_startups.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  layers           = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  memory_size      = 512
  timeout          = 300
  env_vars = {
    BRONZE_BUCKET = module.s3_bronze.bucket_id
  }
  bronze_bucket_arn = module.s3_bronze.arn
  enable_schedule   = true
  alert_email       = var.alert_email
}

# Remotive worldwide remote jobs
module "remotive_ingestor" {
  source           = "./modules/lambda"
  function_name    = "dataforge-remotive-ingestor"
  handler          = "ingest_remotive.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  layers           = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  memory_size      = 512
  timeout          = 300
  env_vars = {
    BRONZE_BUCKET = module.s3_bronze.bucket_id
  }
  bronze_bucket_arn = module.s3_bronze.arn
  enable_schedule   = true
  alert_email       = var.alert_email
}

# Himalayas worldwide remote jobs
module "himalayas_ingestor" {
  source           = "./modules/lambda"
  function_name    = "dataforge-himalayas-ingestor"
  handler          = "ingest_himalayas.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  layers           = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  memory_size      = 512
  timeout          = 300
  env_vars = {
    BRONZE_BUCKET = module.s3_bronze.bucket_id
  }
  bronze_bucket_arn = module.s3_bronze.arn
  enable_schedule   = true
  alert_email       = var.alert_email
}

# Jobicy worldwide remote jobs
module "jobicy_ingestor" {
  source           = "./modules/lambda"
  function_name    = "dataforge-jobicy-ingestor"
  handler          = "ingest_jobicy.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  layers           = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  memory_size      = 512
  timeout          = 300
  env_vars = {
    BRONZE_BUCKET = module.s3_bronze.bucket_id
  }
  bronze_bucket_arn = module.s3_bronze.arn
  enable_schedule   = true
  alert_email       = var.alert_email
}


# Silver Transformer (SCD Type 2 Logic)
module "transformer_lambda" {
  source           = "./modules/lambda"
  function_name    = "dataforge-transformer"
  handler          = "silver_transformer.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  memory_size      = 2048
  timeout          = 600
  env_vars = {
    SILVER_PATH   = "s3://${module.s3_silver.bucket_id}/cleaned/jobs_history.parquet/"
    GOLD_BUCKET   = module.s3_gold.bucket_id
    BRONZE_BUCKET = module.s3_bronze.bucket_id
  }
  layers              = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  bronze_bucket_arn   = module.s3_bronze.arn
  enable_schedule     = true
  schedule_expression = "cron(30 20 * * ? *)"
  enable_alerts       = true
  alert_email         = var.alert_email
}

# Gold Generator (runs after Silver is updated)
module "gold_lambda" {
  source           = "./modules/lambda"
  function_name    = "dataforge-gold-generator"
  handler          = "gold_generator.lambda_handler"
  lambda_role_arn  = module.iam.lambda_role_arn
  lambda_role_name = module.iam.lambda_role_name
  source_dir       = "../src"
  memory_size      = 2048
  timeout          = 900
  layers           = ["arn:aws:lambda:eu-central-1:336392948345:layer:AWSSDKPandas-Python311:12"]
  env_vars = {
    SILVER_PATH = "s3://${module.s3_silver.bucket_id}/cleaned/jobs_history.parquet/"
    GOLD_BUCKET = module.s3_gold.bucket_id
    # Gold must stay under 900s: use prior enrichment CSV + rules. Live LLM = enrichment Lambda.
    AI_ENABLED              = "true"
    AUDIENCE_AI_MAX         = "0"
    INGEST_REVIEW_AGENT     = "true"
    INGEST_REVIEW_USE_LLM   = "false"
    INGEST_REVIEW_MAX_LLM   = "0"
    OPENAI_COMPLETION_MODEL = "gpt-4o-mini"
    OPENAI_EMBEDDING_MODEL  = "text-embedding-3-small"
    OPENAI_API_KEY_SSM      = "/dataforge/openai_api_key"
  }
  bronze_bucket_arn = module.s3_bronze.arn
  enable_alerts     = true
  alert_email       = var.alert_email
}

# --- 4. AUTOMATION & TRIGGERS ---


# Transform-complete marker → gold generator. Scoped to the marker prefix so
# Gold fires exactly once per run, only after both Silver partitions are
# fully written (not on every intermediate partition file).
resource "aws_s3_bucket_notification" "on_silver_upload" {
  bucket = module.s3_silver.bucket_id
  lambda_function {
    lambda_function_arn = module.gold_lambda.lambda_function_arn
    events              = ["s3:ObjectCreated:*"]
    filter_prefix       = "gold_trigger/"
    filter_suffix       = ".parquet"
  }
  depends_on = [module.gold_lambda]
}

resource "aws_lambda_permission" "allow_silver_s3" {
  statement_id  = "AllowSilverS3Invoke"
  action        = "lambda:InvokeFunction"
  function_name = module.gold_lambda.lambda_function_arn
  principal     = "s3.amazonaws.com"
  source_arn    = module.s3_silver.arn
}

output "account_id" {
  value = local.account_id
}

output "bronze_bucket" {
  value = local.bronze_bucket
}

output "silver_bucket" {
  value = local.silver_bucket
}

output "gold_bucket" {
  value = local.gold_bucket
}
