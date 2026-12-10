variable "repositories" {
  type        = list(string)
  description = "Repository names to create"
}

variable "keep_images" {
  type        = number
  default     = 10
  description = "Images kept per repository"
}
