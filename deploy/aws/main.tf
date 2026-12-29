# The streaming lakehouse on one EC2 instance: the same Docker Compose stack as on a laptop.
# deploy.sh runs this, then uploads the project over SSH and runs ./start.sh.
#
# Created: an SSH key pair, a security group open only to allowed_cidrs (the deploying
# machine's public IP by default), and one instance in the default VPC. Nothing else.

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws   = { source = "hashicorp/aws", version = "~> 6.0" }
    tls   = { source = "hashicorp/tls", version = "~> 4.0" }
    local = { source = "hashicorp/local", version = "~> 2.5" }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = var.name, ManagedBy = "terraform" }
  }
}

locals {
  # Graviton families (m7g, t4g, c8g, ...) are arm64, like the Macs the workshop runs on.
  arch = can(regex("^[a-z]+[0-9]+[a-z]*g[a-z]*\\.", var.instance_type)) ? "arm64" : "amd64"
}

# ── Where ────────────────────────────────────────────────────────────────────

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

# The current Ubuntu 24.04 LTS image, from Canonical's public SSM parameter.
data "aws_ssm_parameter" "ubuntu" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/${local.arch}/hvm/ebs-gp3/ami-id"
}

# ── SSH key: generated here, private half saved next to this file (gitignored) ──

resource "tls_private_key" "ssh" {
  algorithm = "ED25519"
}

resource "aws_key_pair" "ssh" {
  key_name_prefix = "${var.name}-"
  public_key      = tls_private_key.ssh.public_key_openssh
}

resource "local_sensitive_file" "ssh_key" {
  filename        = "${path.module}/${var.name}-key.pem"
  content         = tls_private_key.ssh.private_key_openssh
  file_permission = "0600"
}

# ── Firewall: every port the labs use, only from allowed_cidrs ────────────────

resource "aws_security_group" "stack" {
  name_prefix = "${var.name}-"
  description = "Streamhouse workshop: SSH and the lab UIs, from allowed_cidrs only"
  vpc_id      = data.aws_vpc.default.id

  dynamic "ingress" {
    for_each = var.ports
    content {
      description = ingress.key
      from_port   = ingress.value[0]
      to_port     = ingress.value[1]
      protocol    = "tcp"
      cidr_blocks = var.allowed_cidrs
    }
  }

  egress {
    description = "Images, JARs and Python packages"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  lifecycle {
    create_before_destroy = true
  }
}

# ── The instance ─────────────────────────────────────────────────────────────

resource "aws_instance" "stack" {
  ami                    = nonsensitive(data.aws_ssm_parameter.ubuntu.value)
  instance_type          = var.instance_type
  subnet_id              = sort(data.aws_subnets.default.ids)[0]
  vpc_security_group_ids = [aws_security_group.stack.id]
  key_name               = aws_key_pair.ssh.key_name
  user_data              = file("${path.module}/user-data.sh")

  associate_public_ip_address = true

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.disk_gb
    encrypted             = true
    delete_on_termination = true
  }

  metadata_options {
    http_tokens = "required"
  }

  tags = { Name = var.name }

  lifecycle {
    # A newer Ubuntu image must not replace a running workshop.
    ignore_changes = [ami]
  }
}
