variable "name" {
  description = "Prefix for every resource, and the instance's Name tag."
  type        = string
  default     = "streamhouse"
}

variable "region" {
  description = "AWS region. deploy.sh passes AWS_REGION, or the AWS CLI's configured region."
  type        = string
}

variable "instance_type" {
  description = "8 vCPU and 32 GB: the stack uses 7-8 GB with every lab job running, and Flink, Trino and Fluss keep the CPU busy. m7g.xlarge (4 vCPU, 16 GB) is the minimum. Graviton (arm64) is cheaper for the same size."
  type        = string
  default     = "m7g.2xlarge"
}

variable "disk_gb" {
  description = "Root volume: images (~11 GB), JARs, Docker volumes."
  type        = number
  default     = 40
}

variable "allowed_cidrs" {
  description = "Who may reach the instance. deploy.sh sets it to the deploying machine's public IP (/32)."
  type        = list(string)

  validation {
    condition     = length(var.allowed_cidrs) > 0 && !contains(var.allowed_cidrs, "0.0.0.0/0")
    error_message = "Give at least one CIDR, and not 0.0.0.0/0: the lab UIs have default passwords."
  }
}

variable "ports" {
  description = "TCP port ranges to open, by name."
  type        = map(tuple([number, number]))
  default = {
    "ssh"                          = [22, 22]
    "homepage"                     = [80, 80]
    "grafana"                      = [3000, 3000]
    "postgres shop, dwh"           = [5432, 5433]
    "trino, flink, kafbat, editor" = [8080, 8084]
    "fluss mcp"                    = [8090, 8090]
    "polaris"                      = [8181, 8181]
    "cloudbeaver"                  = [8978, 8978]
    "minio"                        = [9000, 9001]
  }
}
