output "cluster_id" {
  description = "Used by fault-inject.sh (F4) and the dashboard"
  value       = aws_elasticache_cluster.this.cluster_id
}

output "address" {
  description = "host:port"
  value       = "${aws_elasticache_cluster.this.cache_nodes[0].address}:${aws_elasticache_cluster.this.port}"
}
