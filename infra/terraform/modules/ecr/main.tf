# One image repo per component: booking service, Raft node (Nishit), Locust load generator.
# Empty repos cost nothing; force_delete lets destroy remove pushed images.
resource "aws_ecr_repository" "this" {
  for_each     = toset(var.repositories)
  name         = each.key
  force_delete = true
}

# Every deploy pushes a new commit-tagged image; keep only the most recent ones
resource "aws_ecr_lifecycle_policy" "this" {
  for_each   = aws_ecr_repository.this
  repository = each.value.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the last ${var.keep_images} images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = var.keep_images
      }
      action = { type = "expire" }
    }]
  })
}
