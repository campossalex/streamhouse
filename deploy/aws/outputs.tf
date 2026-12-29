output "public_ip" {
  value = aws_instance.stack.public_ip
}

output "instance_id" {
  value = aws_instance.stack.id
}

output "ssh_key_file" {
  value = local_sensitive_file.ssh_key.filename
}

output "ssh" {
  value = "ssh -i ${local_sensitive_file.ssh_key.filename} ubuntu@${aws_instance.stack.public_ip}"
}

output "homepage" {
  value = "http://${aws_instance.stack.public_ip}"
}
