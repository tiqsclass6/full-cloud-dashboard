locals {
  name = "lakehouse-${var.environment}"

  azs = [
    "${var.region}a",
    "${var.region}b",
    "${var.region}c"
  ]
}

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "6.7.3"

  name = local.name
  cidr = var.vpc_cidr
  azs  = local.azs

  # Subnet Configuration
  private_subnets = [for i in range(3) : cidrsubnet(var.vpc_cidr, 4, i)]      # /20 each
  public_subnets  = [for i in range(3) : cidrsubnet(var.vpc_cidr, 8, 48 + i)] # /24 each

  # NAT Gateway Configuration
  # One NAT gateway instead of one per Availability Zone.
  # Reduces costs for ephemeral environments but provides less zone resilience.
  enable_nat_gateway = true
  single_nat_gateway = true

  # DNS Configuration
  enable_dns_hostnames = true
  enable_dns_support   = true

  # Private Subnet Tags
  private_subnet_tags = {
    "kubernetes.io/role/internal-elb" = "1"
  }

  # Public Subnet Tags
  public_subnet_tags = {
    "kubernetes.io/role/elb" = "1"
  }
}

# S3 traffic from private subnets stays within the AWS network,
# avoiding NAT gateway data processing charges.

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = module.vpc.vpc_id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = module.vpc.private_route_table_ids

  tags = {
    Name = "${local.name}-s3"
  }
}
