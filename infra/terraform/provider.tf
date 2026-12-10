terraform {
  required_version = ">= 1.6"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.7"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

provider "aws" {
  region = var.aws_region

  # Every resource is tagged, so Cost Explorer and the console can filter on the project
  default_tags {
    tags = {
      Project   = "surge-proof-clinic-booking"
      ManagedBy = "terraform"
    }
  }
}
