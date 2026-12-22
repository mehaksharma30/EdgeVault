terraform {
  required_version = ">= 1.6, < 2.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100"
    }
  }
}
variable "region" {
  type    = string
  default = "us-east-1"
}
variable "private_subnet_id" { type = string }
variable "ami_id" {
  type        = string
  description = "Trusted x86_64 Linux image with Docker Compose, git and SSM Agent"
}
provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = "EdgeVault" }
  }
}
data "aws_subnet" "selected" { id = var.private_subnet_id }
resource "aws_s3_bucket" "objects" {
  bucket_prefix = "edgevault-objects-"
  force_destroy = false
}
resource "aws_s3_bucket_public_access_block" "objects" {
  bucket                  = aws_s3_bucket.objects.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_versioning" "objects" {
  bucket = aws_s3_bucket.objects.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "objects" {
  bucket = aws_s3_bucket.objects.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_bucket_policy" "tls" {
  bucket     = aws_s3_bucket.objects.id
  depends_on = [aws_s3_bucket_public_access_block.objects]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.objects.arn, "${aws_s3_bucket.objects.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}
resource "aws_iam_role" "host" {
  name_prefix = "edgevault-"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Action = "sts:AssumeRole", Effect = "Allow", Principal = { Service = "ec2.amazonaws.com" } }]
  })
}
resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.host.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}
resource "aws_iam_role_policy" "storage" {
  role = aws_iam_role.host.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:PutObject", "s3:GetObject"]
      Resource = "${aws_s3_bucket.objects.arn}/*"
    }]
  })
}
resource "aws_iam_instance_profile" "host" { role = aws_iam_role.host.name }
resource "aws_security_group" "private" {
  vpc_id      = data.aws_subnet.selected.vpc_id
  description = "Outbound TLS only for SSM, S3 and dependency registries"
  egress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}
resource "aws_instance" "host" {
  ami                         = var.ami_id
  instance_type               = "t3.large"
  subnet_id                   = data.aws_subnet.selected.id
  associate_public_ip_address = false
  iam_instance_profile        = aws_iam_instance_profile.host.name
  vpc_security_group_ids      = [aws_security_group.private.id]
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }
  root_block_device {
    volume_type           = "gp3"
    volume_size           = 60
    encrypted             = true
    delete_on_termination = false
  }
  tags = { Name = "edgevault-private" }
}
output "instance_id" { value = aws_instance.host.id }
output "bucket" { value = aws_s3_bucket.objects.id }
