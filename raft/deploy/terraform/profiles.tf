# Profile defaults: everything a variable left at null comes from here.
locals {
  p = {
    learnerlab = {
      raft_type        = "c7g.large"
      instance_store   = false
      loadgen_count    = 1
      loadgen_type     = "c7g.large"
      monitor_type     = "t4g.small"
      aurora_class     = "db.t4g.medium"
      rds_class        = "db.t4g.medium"
      create_iam       = false
      rds_multi_az     = false # Learner Lab refuses Multi-AZ RDS
      aurora_io_opt    = false
      gomemlimit_ratio = 0.75
    }
    ideal = {
      raft_type        = "m7gd.xlarge"
      instance_store   = true
      loadgen_count    = 2
      loadgen_type     = "c7gn.large"
      monitor_type     = "t4g.medium"
      aurora_class     = "db.r7g.large"
      rds_class        = "db.m7g.large"
      create_iam       = true
      rds_multi_az     = true
      aurora_io_opt    = true
      gomemlimit_ratio = 0.8
    }
  }[var.profile]

  raft_type      = coalesce(var.raft_instance_type, local.p.raft_type)
  instance_store = coalesce(var.wal_on_instance_store, local.p.instance_store)
  loadgen_count  = coalesce(var.loadgen_count, local.p.loadgen_count)
  loadgen_type   = coalesce(var.loadgen_instance_type, local.p.loadgen_type)
  aurora_class   = coalesce(var.aurora_instance_class, local.p.aurora_class)
  rds_class      = coalesce(var.rds_instance_class, local.p.rds_class)
  create_iam     = coalesce(var.create_iam, local.p.create_iam)
}
